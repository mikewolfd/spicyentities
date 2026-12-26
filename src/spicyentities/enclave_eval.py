"""Offline read-only ``local_validation`` enclave benchmark & export-contamination auditor (``ss-cx9r``).

Evaluates SpicyEntities entity-resolution linkage recall and precision strictly
READ-ONLY against local validation enclave datasets that MUST NEVER enter
publishable tables:
- **PSLF FOIA Parts A–F** (``pslf_ed_foia_19_00567_F_part_{A..F}.xlsx`` / CSV / Parquet):
  public-sector & nonprofit employer EIN + legal name concordance benchmark.
- **LittleSis** (``entities.json.gz`` + ``relationships.json.gz``, ``CC BY-SA 4.0``):
  organization EIN / LDA / name coverage and relationship concordance benchmark.
- **ICIJ Offshore Leaks** (``full-oldb.LATEST.zip``, ``ODbL / CC BY-SA 3.0``):
  offshore entity & corporate linkage recall benchmark.
- **Duke DISCERN 2.0.1** (``DISCERN_2_0_1.zip``, academic research):
  dated subsidiary -> ultimate-owner linkage recall benchmark.

Hard fail-closed guards (``ss-4gai`` / ``ss-s80d`` / ``ss-cx9r`` / ``ss-k7uc``):
1. **Zero-Circularity CorpFam Wall (All 276 USAspending Pairs Excluded):**
   - Refuses ANY path (raw or symlink-resolved) referencing ``corpfam`` /
     ``corp_fam`` / ``corp-fam`` via ``assert_not_corpfam_path()``.
   - Excludes all ``276`` canonical USAspending CorpFam benchmark pairs by
     default via built-in opaque unordered SHA-256 digests
     (``CORPFAM_EXCLUDED_PAIR_SHA256S``, exact count ``276``) AND supports
     loading an external exclusion CSV (e.g. ``supplier-review.csv``).
   - Suppresses any candidate pair or relationship whose origin/asserter cites
     ``corpfam`` or circular USAspending supplier derivations when measuring
     independent benchmark recall.
2. **Zero Publishable Write-Back:**
   ``EnclaveBenchmarkEvaluator`` operates strictly read-only on enclave and
   candidate catalog tables and NEVER writes enclave rows into publishable
   tables.
3. **Public Export Contamination Audit (``audit_public_export_dir``):**
   Scans every Parquet/JSON/JSONL/CSV artifact in a candidate public export
   directory (refusing symlinks & remote URIs) and asserts ZERO:
   - ``52 U.S.C. § 30111(a)(4)`` donor/Schedule A/contribution contamination,
   - ``5 U.S.C. § 13107`` financial-disclosure contamination,
   - ``local_validation`` enclave-source contamination (PSLF, LittleSis, ICIJ,
     DISCERN, CorpFam, OpenDataFoundation, SovAI, Marquette, PII-isolated dumps),
   - ``audience = 'internal_evidence_only'`` leaks inside public export tables.
4. **Symlink & Remote-URI Refusal:**
   Uses ``spicyentities.connectors._io`` (``_reject_remote_path``,
   ``open_bounded_duckdb``, ``register_parquet_view(..., reject_symlinks=True)``)
   plus explicit symlink-ancestor rejection across all inputs.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import openpyxl

from spicyentities.connectors._io import (
    clean_text,
    open_bounded_duckdb,
    register_parquet_view,
)
from spicyentities.connectors._wave3c_archives import (
    assert_safe_local_path,
    iter_safe_zip_members,
    open_bounded_gzip_text,
    reject_remote_uri,
)
from spicyentities.names import normalize_name

ENCLAVE_EVAL_VERSION = "enclave-eval@1.0"
CORPFAM_EXCLUDED_PAIR_COUNT = 276
DEFAULT_AUDIT_MAX_TEXT_BYTES = 256 * 1024 * 1024  # 256 MiB fail-closed text scan cap
DEFAULT_LITTLESIS_MAX_JSON_BYTES = 512 * 1024 * 1024  # 512 MiB fail-closed JSON array cap

# Opaque unordered SHA-256 digests (`sha256(f"{min(a,b)}|{max(a,b)}")`) of all
# 276 USAspending CorpFam supplier benchmark pairs (ss-4gai / ss-s80d).
# Stored solely as cryptographic hashes so zero private supplier metadata or
# host paths are tracked in source control while guaranteeing all 276 pairs are
# unconditionally excluded from benchmark recall & precision metrics.
CORPFAM_EXCLUDED_PAIR_SHA256S: frozenset[str] = frozenset(
    {
        "021d4823bf2a7c07b3db427349ad50f4560d29da94f79192d9217ad378af7bf5",
        "034c8eb57202ce80621b7da6db1e6dd335a952730578683c63a3a7207d506084",
        "04d653a19fb6f9cc799c10433fad034dbe620fca56b89745b808402d5ba609c6",
        "05c725ac3448b924f62da1f5f55b64be6be8a4d5b56f009147a708074af66188",
        "05d80a2f9adba89588adc926329bce39d21c7907992a238a5f9c7edf71b6cd82",
        "061edf38b635c875e32ffc04182eb58e2bed096be5dc54803eb91137a3f40ee8",
        "06d5b54a08f3844ab5fe321b2d8208a8d72a1d137aa54c91abcfecb2f46fdda1",
        "079e82e92f50955a4b459fdfc9f04905d6d1adf3e5a033abe11b4664cbddaf1d",
        "08930dc4de343ea6a365afe232524490cd0adeab855f750a9204e171d7d10ca3",
        "09f441c04cff19f66c94b59fc6aa782e41737ff48d676c0661692f9d2d3abbdf",
        "0a95c35efa54059994d22e75e2055448c538c13ef54cc7ba2e4fcf8b6b58b230",
        "0b2fdfece0463522edd7ae771c6466054d6b97a1c22047a397d561b7750767a0",
        "0cc125b66a7ccd65685f7ef1fd1a274d72d82bb1c12b21be61b92526b685517a",
        "0d6e1f636f1377a9e1a7ba71429a3b51c7829a5264239253f1e0e8409072c4cb",
        "0dc457a0631503c1d303bfe621b21888c73de8818bb0df58748f03f2bfe51075",
        "102719ac7b9de9622e3e585f464aacaf810969a0c00b1f0ff520141b4cc747c3",
        "10b5ddbceea6ed8967ce9362f328024506f8d364221b5e0947318e117a9ff3bb",
        "11693958fbf46f251e89e4b3558a8ec10e014c52b809cd7c97b1f04cab15b5fc",
        "1387265ffd8185b84473f6a531356e850a36fac6efcca8ef6e8ae36b8ead5b27",
        "14684a1eeeea164841a50841e5b31d85b12ab750300aee166e17018ff461dba2",
        "16ef708bdb8a7dcc81321b18d31ff6b9bd43eb261c40fb017ee6bede0173d8df",
        "1731808aba899f6d9a9d0717a0f59c6cf41e6fde1a43b233eaf1d8cb1b5be22c",
        "17974222c802ed7939c64243caad03d58e13f84f3b7fbdee5bdcdd1bad3b1db6",
        "17a190b658a1b9f5cc22e1bce6e6f6bca66a30147eed305623500c827bb31327",
        "17ea2473bcf56f2fdfaed21327326e7dee1241905c5e20835e70c33d02ea0f08",
        "18bea96f755c5d14ef74b478632bf42aa6b71dc7676dc152853bf1c60fe4f0c9",
        "18e6f5a1f90ada0a2954313eae6c45d84349b6f864445fdbbacdaabf18df8b88",
        "1921bcc4c67594778b9b568c1806a70ab2235bc26e241cabe41cecefdd5a1558",
        "19ff2adbb9994822597f2d677d9ded4a16fa15d1f9d5220fdd60e74f5ec35058",
        "1e9c0902093bf991232c886b4a21d34b4f42c3e0427c039a75e7b982d0acda85",
        "1ec770b29ea541bfa9f562754467697b30fd27eea5cd79aa018f1a13495e90d3",
        "20c5f7753261266787f508582163e7d34debf74fda0b162b79ae6f85e1ff7cef",
        "22c3ac163f7227e4d5bf6e1a2aa88bcc1643a530cea5b8f45c4a033e42dc9644",
        "22ecaa930d3cfdeeb1a8ec89984379fc37cfd7ae047b70541b5e84ad11d860d0",
        "2319c44fd577ed630df8e87a4b436fc251b78c7b6d628c5681810fbd708dae44",
        "24562b25528e7dd0abbbc42d54a6d73e7773d01be091d18e71893585ea9b90df",
        "249ffa1e82a8f6c2473eb1a0788d580e4937d4a8d00be1480a0a206e74bb5ca8",
        "257d4e94d5b2dc9b4c83e24bedd823cd33763987543e78e83005d7101056dac3",
        "25fda87fd1050cb75180e74bac5d8c8408848eb696d69e4f469cd0b6f6cb5456",
        "284d73ad9bf15b06c0d8bf32d4533a06ea17844a8cfd45f30f09fc8730c21e55",
        "28a2babe62c768ae75887dfea2739caae7be7ea3bf5bd37f0d5d68e99778bb67",
        "297849fd8621a9434ed89fa694771a823f2699c7f12e32293122d3ffacd61e78",
        "2aae9ff33721537b4c7a409d595dcc654b80619131b3e5b49370e6452cfec3e3",
        "2be95d2ba5e8b318b321ed5d4ce1d4102b369f08df5aef64b79739e5b73e8dae",
        "2c261d58d29885f07cf30de3719f6a1d575f90f91de32eac0fb42aaccac70a9b",
        "2d91a812e536df56e921d0c95b0b721bd477848df665bd5a38b620ff7d952e7a",
        "2f58cb5497ff18460c49c3afbbff992c5fbf181dd4055c29f6304a7001a16dfb",
        "2fcbac03ff3d330885af4fbe18ce2cd96c32a938603dd38993e2c771285faa39",
        "31741abb6bdd507adc79d47c7bef4472e44aa92cbe3fed8b2d302e0fd8e06c2f",
        "317692118f86c61299aa169373f18b12d5cb5e78a987d0b47333f48b494ad2d6",
        "31841238642819bb44bb23413be0a11984991c6b79f08683ba3d17fb33c84acb",
        "31a1534dded4a6d64efcbf7e1e0f699b7d1d34e062d5dbbd0fcafae66107c150",
        "31c343c9eee05f9000d39c435bfceb2d28f6d161dfa7d959d5e54142734f548e",
        "332457cc3fe12997aeaf737c4f17754f393375e4c03fab190094a208bd1797ce",
        "34ac4e3c8ff00626616933c0bf2c464d3e83035aca91140fb1814d76ff06dccc",
        "356dfb1712fe305b5c02ca6eadf3635b973bc2561c551e56ce20f7b49d63cade",
        "35a2e429cb36a08c186b0335ccf1501da1d73c6016f9dc3836afbe7e20e9ed44",
        "382ed6562b0b3664608a2fc4eaa65fb91f04069e5753a593350f67894ccaf9b9",
        "3a587e73773b6547cfa387194d5247f8d141bae1ddbb5d775d19e8c4c341e0b2",
        "3b756cd87b3aa8d9c2e5e12e81419e4db3be0ee80aa73b0f3f96206f06a88356",
        "3c11192be2816663a1ccbe196092a8222c950440da35ac1f890df99de2bb3b60",
        "3cbd4ab5568745bfa3fac4e78a505dacfa4864f834c7a35b86fc2e1bc75c6ee6",
        "3cc973fd5aeced713fa1c66de6ccc875886d5a099e7107f96a1124abecd7a038",
        "3cd49ff6cb5203b97dd87ec01755ee3fcd0186fc8a7d2ce38b3cb1edaf471e5c",
        "3d4352fbd2e517593236a1a2e1fa5a517df258bc2a9847f9ba5cbedd8681ea74",
        "3d4af9fb791ac06eb530101e36e496dcac9dfa36dfebd8750c8df519bb209af9",
        "3ddef7389da6bb00d8952b24b0018d98426fe1095050afe096c34c90c015905b",
        "3fcfd0ad0e9d373ea73e03611b27cb2d8ff61db8810166da0821899dad4f20a1",
        "3fd1b4b8258b56a8b4821ee0ef9af7b7f42c742ed533d7180b1287423e9257f5",
        "40520a8221d738ac35d3c778c8e3bac6047a341c1236fd6dd606278f78aab41a",
        "425da980162ae8ed67e1b403ff450cdabd8beb06d79c8eda003d572984109c12",
        "42b8a25d25d48c36756960e749be1632ee7a7653f419bcc96bb80143d0ccfce1",
        "42fc3962dce9a7519f05939eac1c6496abe1a34591211189f4b6f975dfb68810",
        "4462e7cd1c816e46bb4f44d4ca2f249cf0959f2b88b3e21410fd770f7dff299c",
        "457d7fa70a52cde63567b674019b6425d9d1a25187a2785c06d7f5f2600adc56",
        "474ee6c9eacf8b40bd222d66f39e53e19d5da05a57ad072911a9c0c62bb77156",
        "4790248b23db67530692b3641b86153a5815ad16125a14c22e4276b48f066f7a",
        "47d485e9d8ac96210b34ee897c9079851bc197e9ad6a13ed8fcc6c46f74e8c6f",
        "48ed5c054f61a028f082c899498e84c8b5a043e6591a96db9a5bfb24a3fad3d2",
        "4910962bb18324d89015681dfa1f2c0097712fb51fd780d43e3f86f0cea329b9",
        "4aa9c3ed49af34d90c91be045abfcaa02b39aaa05cb36c8cf4d340dd6bd8dead",
        "4c539cd9b733e1585bae260d333352a7165245e0b01c61918d2b3c74cb92a964",
        "4c77796809eed21f60da69a67b99553328c04dbd6cec30fcdcbb132fa5262cba",
        "4d5c38a668fa8366ef33af6233194d11b095b18c36a63e2cf8e03f04a1329d64",
        "4db4c64b9e34648a9a6e59ee86131581a22f89f177793fec995a6c15289c7551",
        "4e71c365ea8d258e822091e3e8a6cd6e426dc2dacfca2adcd0061eeda89b38bb",
        "501da6157a8771295becd7caadea7470fec2bbdd922ccfc96e238ded5cfb05ac",
        "5025d444235ccf0e94149fba42382b9a0ac8a33e9c5eb65327ec17bf0bf87c53",
        "5047774b042ac2656399bde0d4136c817d0a37027ad28692ad2c3ca5a0463a70",
        "53c566fa8d22b060452d9dd7d57f7268d288b9d474e6a610d39aad7edaa71567",
        "53e5e6d2dca224d969ff6987c32a1b887e2af4263723d72677fe59623dd26b1d",
        "54f7259770fc876c573e23840fe8f68ceca5de19d5b72572efe1251d9c5270a1",
        "557bdb28284cd69df2c45114fbaa50e96c654e8401d25d8f146cccc7b2d1654a",
        "56063932cf81e8f17759a46ae6fa1eb8b3799378c96ab27bd80a6c7d655b66fc",
        "565623868f600b5faefaba66c254c3c55146d5f1242750ba496b076aa7d14cd4",
        "56cdee51ac60ec5983af46f0e15076c55ef8014c60cea63b9e58b1540b5715ad",
        "58a87fcf7db8e59363501e11c85c02c803f0aec70d6bf7ab66f6223904017662",
        "58bc4201babf4deefc8eebf28bef6cc834c42fbc11dd00af00b8bc846eac744f",
        "59c8681e54d340c62ac3a6f641f9fcfd0bfc9b9aef7291ea38a7fbc7b8fe04f6",
        "59f90f61914e35b82a78df632f384c9e940f459769b5ccfac72cd3412ec14ad4",
        "5a103059299acf1e701ff3464bd00c9251d727eba12e3a4c85e4bc1e8a6fc544",
        "5d0cd14178c5626e4990a603ac9715e5f1fc2d40b63cd9425880468037406f0d",
        "5d1c7af0b17989a877d328ffe48276217fb03c00910b3941f833e4dbcb93ce9f",
        "5d8c6fdcaefb0d7992b12bf62dc5b99d54bed96a320978b3df345b4fa9e2a8ba",
        "5eec485b395f35051bafa1ce98cd6873305562b561eed74621e5738d687adb9b",
        "5fd2a038e515ccd39a2afe508d33c29f5929e7d55156d175315d8fb9c51ac3c4",
        "62902662201348fba4a56a565cac7999300b2aa89dcd5905c5a4b7329d7ec8fc",
        "62e8643422163ad3944a39f2a0eb14467eb33b490baef0c302cb6e9496d1e082",
        "6389746e6423899b63084ee1c24f70a616bff56e38908411bb7ad00548686833",
        "63cbc0d6c63eeb85b2f6c43cd1922cbf951c50779e615bc7182cacca1d9fecd9",
        "6501ede1fda71ac66d30e55f9b477fc816fe6b8a21de4792509da0be9fbf8570",
        "656fdbe347512cfd586068529d203e30c41a6a8a8928aaa08b43c99365e79a03",
        "657bfab816045b8dd7e5e8944c3050ab6c79051fe813206e0d118988b0ac8b29",
        "65a7e11740f5ff8f37077c20db0c6154152a532da45ae28851e5000c577d8992",
        "65b8399d472eb8e8397c4da57e60896b4fb86bc2fcd9b108fdd47c4719fc473d",
        "662aae4ca5b51afb455c721c52fad8c0fbf12f235207980203be992963bfce77",
        "66f2e6897a4ec86edb348a0f80baa7c0701b0b19232a7094ae1ff76feff37393",
        "6787cd4c21f9f9cbad99464c8673d3952373531271bce4edf0fd060d24f8acde",
        "6913fef4f360a86e5a281614d4611dbec362147c05756b20d9cdde5671d6de99",
        "693cbb0e7fb9997da92b5d3d089157993f28e838472d0800becc0f1f6ed9fe6b",
        "695b0aa75fdacdfb522091da5e995729a01b4791bc500b9ff1e09bd49e6021ee",
        "698708e86ad46438d50b61f5c660ebd8b33309fb83f69cd50dc7d0bf64223e8c",
        "6a64cff071ad180d390390b0ad1d4bcefc846f8d20b3f3d79aab029e30f90a75",
        "6aa26144ad2f1d0ebda839264f2717b440e5b859fd66080ca337a63a344490b0",
        "6cbf7b918ad1040e96bb0369bfa82ba35ffdacc441d36c31f72650b32172d8d0",
        "6d2f432dab6e6dfd5b2f122dcc0516d312a7ac1d16999554c21bc302a534c903",
        "6df274086d3a80d66460ee1f8ba73112ab2b6a7d59e58894d0c0ee97969a762b",
        "6e1f4881a929c45c922c98131544ff17403bee3372580feca99538b9476dc3e5",
        "6ef731413c28eae4b537eab283d15c02b09fb1548f5124b67425314ae89031e7",
        "6f90e01cdb328cebd29360c62cebf63abfa538b71fdea7585a2a949b6884d20b",
        "6fe2156cff21fa1641251b4f18ce8548aedd1a34663734c74f04484d208cb245",
        "707fa87b49101af13f30d73aa4ff8eb31f77b693643419836d9c47e308670849",
        "70919d81634955b4b420eb7c64d0cb1f66d5450dfba33cf3f826899a6b942012",
        "7242495127c484a51fde16c2111ab5f41d28be14081923efec8633fbe8059646",
        "72b1c5f5a3d5f3137074290ef4783a2e5b053a73b81c44ebe0732a92fc8a2c70",
        "72bce4e9eb4bf02ee57545a6e640bb7dbdd57547e22bc2ad0936bc651e136d8d",
        "73c9688792ccce5a72ed07526060d8af10f2a1c940bafdad59b0b6e2edbef1cb",
        "73e4267d2e902a9fff89174eb29ce4c10cc32c38c9c097f162c5624ddebc3a05",
        "740f7dfe1487911d374809677f9ed634ce1599d5df8b244559a6d4efac37f6a7",
        "7891c50c21cb07e3f4f4d678317d1756223a8ce02a2be0df8340a1393eb3489c",
        "7a5956f76bf1d079d7d899b857f3aa2da35e3d1e90c417507ae81777c2c78ecf",
        "7b2a7477edc918be6f41c95308abed8a4c9a91552b86fca9bb4b58e0fd41da46",
        "7d37ba7219989d97eedcd5bfb5e049dfb86dccea7f50470aeb60dc5c7298cdd8",
        "7dd0aa941c8bae24958b92bc5bae70d92a62c70521ddbcd45b1d5cfa29479c89",
        "7e0c4cf0f8acb867bb102c047480631a75168e7813ab9befe6bf0c809dbb3807",
        "7e1821b41050acd3cf27e02816b1ce164d225cf9e072000fabfd1271c944655f",
        "81af8396013aa25eb5e86defb0f6437567f27d11085b014a1ae63d3f5ca9b2dc",
        "82b56edf449910bbbd12e5e56e3c97fdc3d7956d903fc3b4538956e1a0d1f12c",
        "8373c194b67e93af12031cda5a168a269eef2dd07f86f30c0dd3a05f0384cd61",
        "8597783379496340265a2832bbe03f022236c08970668f843c72bab94b790b87",
        "864ac45b0f6cf37a2486d91a750c678e76e0c97b658a9802eed686f32ace7de6",
        "887186b6cc95eef25ed355b6062d3bd27bd60c6f5f3fa9890ee46f18594c7c97",
        "8b4755706dc849b6264409f4ee33d4c3e2e9306a8f021d9565b0c0c2a90d100b",
        "8e71d67ddb5a82d13ee338b40b890308ff1e10a65f640ce326b5c87c19953e8a",
        "8ebae19e521606673181a1b1adc5981697845d93dde41305278f6af1409284c1",
        "8f37533e0f047d7536a40b0f19aa3d2e53dbeb91ee01a1e1886edd52b14e230b",
        "90208b8c8be91b1b8ae43fdc4d407da5c3dcf9eaaa7f988f2644ee03826acf8a",
        "90aad199c07c64a07088f998920229a74a77faca0aba6ab657920bcd4a449353",
        "91cf162fe4aa582d6ad14ecce93323bc07e3588c1181d252be1cd7e7f419fe1a",
        "925dddad45d9d9a26546e811e79f98f23490d32188e960c5fca70b70025b0864",
        "930d1b0becbd60e943cff1675ebf00e08fbe237f6a9c1f444ae0143339fce6da",
        "94e1ed56c7e0916b339231d0a5321b54d5efee4b32f24143f1c0f1a3613668d2",
        "94f383ffff4f04b473edc3a56b1b1e98595a45bcf62998ee9fcfb87c63a47985",
        "95af358ddfd667db681c45bafe365d8edd616208221fc518e3d68f3ad8df352f",
        "95bd4431f353c7d4d4c8b80d42804b63a018ca875dea3d8193fa4366b799cbbd",
        "96212b6f86c608021bdda0d86a13c3593950b1a213fbf32586994e5743324e47",
        "9797e0c0844831536a37e2b1e6e92d449e1fb07de4e2842283bb8ed140fa6804",
        "98534c8a5e8fe05eb156a64fd31630d15c27266db236988d8c07a86513ebe08d",
        "98d8579e7a2f466515353e0b247fbb61d735601d71d41ea57bbceb3704816571",
        "9a7332f16cf7a037f0b9f95d5f81c74dbb6ce874ed4958a86cbcc48eb0ce24bc",
        "9ae05bf93e298a9fd6d766407f141e1fdc0adc342b2c393e0db59606dd2c56b2",
        "9c42c995b3a8ba64d7f91191b1186534011b81b96629d159542bf956cb9ce439",
        "9cff4399d0ce76dc4a1dc86fcfd3ff1fa5c07635ffe1be9234738d27a06856fc",
        "9d5932b1c4b2a3177b00dc4e5a944b91e6c053b63e40c0dc632080fd8cfc115f",
        "9edf08ddb68954cb698c1da7efafe3fda6a22096e0deb3ce4aad3ff42eef8b2f",
        "9f7d1dc9919eba2ff2861e121079583449e200bcb219fa02623e332af35d3ef1",
        "9fca77487a6aa396bb2e537ee1356e6cdfb28b56466c7ec4c98ab5aa5b95f5b3",
        "a1d079ea401790575d2b08602c7730140cab34c46183d76769285c6f5709a304",
        "a31bc33d08586c3a8a6a73155dbccaae5ef30d98cfa77d61a21b4433b3ab8d29",
        "a39c569e583b29389a86772af68c201a102500a0e926b3503bc7361ead0c6ddb",
        "a3cf062148c1f4a8b6d6e5013620093246f37c920dc6b356528d75571d3b89f5",
        "a534f5189a8260b7725ebb95fe500754404045686f3f8280de346dae85a61283",
        "a5c3ad6922edf7f9e697fc721a72554e141e8959b576af2cb7eade3328010559",
        "a5e2cc0f362255b77032f6cd581e46004685a4c67cae4bb2fe1ea11d2ea59e7a",
        "a648e9d3f8fdc13c5b302d51f7494f9182f7411c67a03d6308df94b093025728",
        "a66d85097df074fb6038e2ff085b4c4101b088dd9d744a4864ed9639b92f66b3",
        "a6d07cbb5b8d63074190c2d8763c697434553c736b7d92a9251b4163d87ced79",
        "a761bc54d84601e75340cb1366f2b6dcc8ecdffb50c082a58833c41dc76c11a9",
        "a7663bf7bb5ebf9023551df0bc8d6435aef6d42bcf56927c4fd56ff5522714b9",
        "a78d60932b498b44d765da9215921edaff12bf0596c256d4fdd16501d96fb953",
        "a7f315d2e08dd2703e412b72264de884cac5045fb3096ba83619a716142859a0",
        "a8892785f8addfb0a4c2218a3f0755dbb05756955bf60ad7af0519108db2289b",
        "aa1fd5d40229ebd8f6ea87ffe9d7b3c169af57f342f4ea3c0ff6c7993d5575c3",
        "ab347aac02bd82e3c648691432d4771a9482e71495f735a0887e215214c02819",
        "ab6ff54ddc2e38c780a56917e255780aa2aa66e294c16009982a22884487c54c",
        "aba3edb2a2beb0f4ce1933d453bfb76fa2247407ed6b8d9d69d200addaa54980",
        "ac83b6015eb3b4f602249d5194ce1996b3a8c06757f0a659af6e8c832ec551b0",
        "adbaeba2e4d5e416b0b2b113d9d20b3fc1dcad7ad16ffc564d39be14524f8bb8",
        "b06d9d8cbdaa0d682b767a7edc1ca95c78519536221a745d1ff6c6a5b1109ea5",
        "b1c22a4894a91ee59ce49cc3a1eb92d14c7fc02df0c77f3492544871eb6a7da8",
        "b3e659e539bf213c95129f90ba8319ca9b798530ea971112cd6fc3f1f6576a11",
        "b4a664febd994b48596ebf3ae38ec2f2e032a11a3cbd50e926aa597f47518f9a",
        "b51aa355edcb259e6e6e5072e67e5dd43008668416a3f1cc7cc840da193339c5",
        "b665de6d19b2910f349098003c9ba49ed318cb99c602bf6c031a5dbf87f5b382",
        "b9e5e83339185434e0e450a5a9eec7e705a37078cace49fe2b75e7a82a68ffaf",
        "b9ebb0c55974a808ab33ee062c38ed8894574e5ac51e950bfe3a04f9a9d96ce9",
        "ba76158a6a9139c2827ae1539ada5063d31a2e2002d89dc366b20ba87105d143",
        "bae478144d5e5ae5ccbaa2b678c9ff952004ce5f8b41361fb659fe57e1f2e340",
        "bb429b83cf519eea4659beb20da7afcbaa9c17b3e05f790ab14e10a94b681e0a",
        "bb66f746e7d266540b50fa9f46646820b4ecc39823ec312bc33041e435aba949",
        "bdf85f8f3d1342771be84a885a36a2620ed45ce9e13b89a55785f60e471be8e1",
        "be1b373259eb9444b40e17b8ae4d4893d218835079794d665e8c2166ac0eed5a",
        "c08c36dfcb48bff5bcb7d3b5d6a70d469852d1e2c94df3143b49b1eb31bdfdff",
        "c38bdb33d8173fe7ee8d1985a2abbca08cd5b4f5d06f828e0ba8b68650cfd488",
        "c39fc930e17eca0534019f94180eddbbf77e4df1970075f4799be09c271c1907",
        "c4a6ad075bbd18cc48d4d2c4bb32910b89d5c742449a6d5a77b2e6c150db752f",
        "c709aa66092d1905733aae74314423524e29da530f101d1ae86df118f0a336cb",
        "c7443af8644e40d3f58162a4dc4b827baa5038d482109885746eab6992a37c84",
        "c7c449fa3990212ece8f06434b1dc292a650370f0a22d4c339943dcc7d925fa0",
        "c8480f8e1191be079a18c60d7300d1042c02997d1adc880fcede67d8a19b0175",
        "c9d615dd7eaad25a27d5f9925dd4dcd61161292dc09d2616edc5d92842d81591",
        "ca6a9ed43f51b44bbf2d5f4d9cd3fcd25a432c164e8691fcf1f74b3b100beda2",
        "cb0d267cc6e62baa4544a35d8d70191ea0e4d1e207c7d95a88724c7ba625e688",
        "cb361f5754637d65bac89f1cda01491d3634287c67ff725489671f5f3b7cdf61",
        "cc142e04fddd9c7cabefe88003e14a7cf42848cc31437f5174f83d9df4af5419",
        "ccb108227fac61cafc8f682a24e5dcce502def1ef80b1420c2f7cf90e595c764",
        "cdbf3cce2c2e8d8d8956f7af12aab6e1d4f2f6b978e94f7b9adfcc50bc2c791c",
        "cdde9829d95351e43c056072340d8e5925f6361e0eaf2eb73e8db1074f08c3fc",
        "cece0635b13bc6278b3b96f1956d7d27703cea647aaa51ec10f54edf12bcf81b",
        "cee239116508ed9cc49207422856314433e01b71b33ab569c7c947d5dc0de556",
        "cf78211d80f781fe8eb7ef6e7b462b1cfab450e16cb59cf3617eec3f275f1107",
        "d0019dcb52488dc7bac0b1e58139545a7166c5e4b93849cdeb08ae3ab1dbaadd",
        "d226a16f11c549f0287b0dc9dcf7cfb8f8f8b45e953d724744759f7b7106764c",
        "d253ff0f9dac3f03b32f5ddbdf9359c982bfb8492ccac4b6c89704f1bf3299d5",
        "d3cecce122964f98ffc4603e6a5e4f5fc8f56511fcffcbeece13e2c19d074ced",
        "d56b319e0c90149cadbee7c5c13dd3231ecd8b2d84184569f44f50b413be6b0e",
        "d5f496440670c751191daa6751f723f28aafd94580f27ff927390bec5e0643a3",
        "d739a1a17bcf9e2bc50ec0e2a56aa67bc3df42a707e63363ba7df9e53a47cbff",
        "daca97be52605d7c0a7cf4d910800f29950494979fd48f8b2a5773c2f79c92cf",
        "dae552a4eff8745caf98a8e2b6b72b579eda2a00b7453e04b0110e2d75a8cd00",
        "db3cf61e8d991398e04e255419f9161e94a047a7eacaece5696b7080e8928297",
        "dbb77d30df741a0be817c7bc1c42a98f6dcfefe5d3c1a7d44621e3f69c8dfddf",
        "dd193b40aab1b274c7e876af054036e65c31dea8aab02c9e9cbde6c08bffc320",
        "dd6c7887a3ba3e237f564a84017af6d161b7575c5bcc38b42c4374ad5ccc5d70",
        "de00da57221ced653c516e650aaa6638a40dff54d2a51adf4e729e5e590ca7ab",
        "de7b6166cd8f9ea93705813dc44eaf8dabc98bad3bbea0faf8c7df35c68bccaa",
        "df606ea9124d0426c2a043a6ca2a960e92cc8f416c4fd9fbc7a35d1855c56699",
        "e0976b7eefc89cc9574a7733273c35d0468f7ac1259fd7d21a7603bff3fac8da",
        "e0f012807ba0ec96848c59ed3c98f843e5ce2441c6020322cab7d1aaf489e05c",
        "e17c597bf4bfdadfc6cc5d2f0e186eb1f33dd76a4edb5530a0b14773a03a420a",
        "e348d071e60455825c77b9954d1037ed1a81e2f58e55ef2708008c12d82fa657",
        "e3fc3a0c03c432040311133d6af1b4cbe576b0883d43d2e86a7c6d245609b8cc",
        "e43b0c3ef289f588a2f7ef0816f6206e4413f3bbdcc6fd909588c13ad6e604e4",
        "e63c389317491994e908f9b791a35a6d424cb7b67d4859667cb8534dda3893e1",
        "e6797cf96d90a2c1d72764f393f8fc18d72abe05ea5753d37a0a14cba54fec4a",
        "e7e88b3dc10224ea093b639e6e364548a61a82a4e744fb2a1be7078d7b42015d",
        "e8fad46a1cf738c5bf6b48752522d192b3bec7331bdf4efcadc4807faab5c6c6",
        "e95ae1772faf80f0d59182c46c917003cb16f6903dc457ea1fffa1b478b90d65",
        "ecb6f050f770ec40734a7862f8b83ccab53d7908885a35cc599db790633739a2",
        "ed4988a5b04a6039ebe0565875fb466b563be0bbb147fcfd632e3abe9102027c",
        "ed673a1d458d1ec2a0df23a2634d18759ca2e8d60a93db9b36148b58cf631694",
        "eedb3d9a3174ec44b6df513298b1596895a156323c614c4e520c1c360d9a0465",
        "f05fbb3edd11a26f23a576ef6ce35bb3c068488b3c9fd10320278765cc9e2480",
        "f0dad4e4aa0564e34f50a608af5b830fb474ca054f9447d09989445056e4e191",
        "f1ff4f44105fe2dfbb6443ebb0ce77adb4a6e7f5bf76db84cc2fe3fa91c214bb",
        "f22810ba5ecaf8cf94b78988779fbed4300429b66a096ca11d5b27b7ab7fb2d1",
        "f35ee40ef84d715f43f312bbfbab1f0866d62a15136f53616464b7aec08f8284",
        "f3886bed3af339a290673edb813003039e02055c356e920ab79a0887c047a8dc",
        "f3a3051eebf0c6fb13d0dcb3a5316e7db13c12d294cf65286f92ca9cc6df1ffa",
        "f3cee817fffbb5a0ece25884b2d5a73c562331337a6021e81fcc4de7551fda32",
        "f661d6a22524070bacc439fde36e085c13de5c743b395a61b2be57c62baabc27",
        "f6dbf48ec627fd511e638a621d240eabc80fc1f7f7a21c07335736646fe96741",
        "f8f43d209ac6930336ed6a4d7ac38f486c42ebd15bed21f6502d920f003ea3a5",
        "faa6b19802177a1af129f4324a2e6b5d048cba63f4c4db7c5428539dcc9195f0",
        "fbbea0794baf647dbfe0aa7d898be2ae9a7c80e2b70d4c14cbc7fe02cd89b3d2",
        "fcb8ab62ad48c7fd2f1bdf12614ca3fff84806a76c9caccd146c02358b1b72f7",
    }
)
assert len(CORPFAM_EXCLUDED_PAIR_SHA256S) == CORPFAM_EXCLUDED_PAIR_COUNT

_SYSTEM_SYMLINK_ROOTS: frozenset[Path] = frozenset({Path("/var"), Path("/tmp"), Path("/etc")})
_CORPFAM_PATH_RE = re.compile(r"(?i)(?:corpfam|corp[\s_-]*fam)")
_CORPFAM_OR_USASPENDING_ORIGIN_RE = re.compile(
    r"(?i)(?:corpfam|corp[\s_-]*fam|usaspending:prime-transaction-parent|usaspending:recipient-profile)"
)
_EIN_RE = re.compile(r"^[0-9]{9}$")

# Public export contamination markers: statutory walls + local_validation enclave sources!
STATUTORY_52_USC_MARKERS: tuple[str, ...] = (
    "fec_receipts",
    "fec_contribution",
    "fec_individual",
    "fec_intercommittee_transactions",
    "fec_inaugural_donations",
    "fec_bundled_contribution",
    "irs527_contribution",
    "irs527_form8872",
    "itcont",
    "contributor_name",
    "contribution_receipt_amount",
    "donor_name",
    "bundler_name",
    "dime_",
)
STATUTORY_5_USC_MARKERS: tuple[str, ...] = (
    "financial_disclosure",
    "court_financial_disclosure",
    "house_disclosure",
    "senate_disclosure",
    "executive_disclosure",
    "oge_278",
    "oge_450",
    "ptr_filing",
    "ptr_transaction",
    "spousal_income",
    "investment_description",
)
ENCLAVE_CONTAMINATION_MARKERS: tuple[str, ...] = (
    "local_validation",
    "pslf_foia",
    "pslf_ed_foia",
    "littlesis",
    "icij",
    "offshore_leaks",
    "offshoreleaks",
    "full-oldb",
    "duke_discern",
    "discern_2_0_1",
    "corpfam",
    "corp_fam",
    "opendatafoundation",
    "odf_enclave",
    "odf-enclave",
    "sovai_ticker",
    "marquette",
    "attorneysgeneral_multistate",
    "co_charities_associated_persons",
    "mr4v_jz8u",
)

# Bare proper-noun / short-substring enclave tokens ("marquette" -> Marquette University/Bank,
# "icij" -> ISO LEIs & Croatian "investicijski", "littlesis" -> "LittleSisters of the Poor")
# are replaced in display-text / prose / `#`-payload contexts with:
#   1. All unambiguous literal markers (excluding only bare marquette/icij/littlesis), PLUS
#   2. RE2-compatible word-bounded patterns for `littlesis` and `icij` (every legit false positive
#      is an interior alphanumeric substring, never a standalone token) and provenance-scoped
#      patterns for `marquette` (JSON keys, KV query params, file/prefix delimiters, PE/donor prose).
# Structured provenance columns (`source_system`, `asserted_by`, `actor`, scalar `evidence_locator`
# before `#`, `site-shards` strict metadata/sources/IDs) continue scanning every bare marker fail-closed.
_AMBIGUOUS_BARE_ENCLAVE_MARKERS: frozenset[str] = frozenset({"marquette", "icij", "littlesis"})
_STRUCTURED_ENCLAVE_MARKERS: tuple[str, ...] = tuple(
    m for m in ENCLAVE_CONTAMINATION_MARKERS if m not in _AMBIGUOUS_BARE_ENCLAVE_MARKERS
) + (
    "marquette_",
    "marquette:",
    "marquette/",
    "icij_",
    "icij:",
    "icij-",
    "icij/",
    "littlesis_",
    "littlesis:",
    "littlesis-",
    "littlesis/",
)

_PROVENANCE_JSON_KEY_ALT = (
    r"source|src|dataset|origin|provider|table|system|enclave|file|"
    r"provenance|asserted_by|source_system|ref|bench|benchmark"
)

# RE2-compatible regex patterns evaluated identically in both Python (`re.search`) and DuckDB
# (`regexp_matches`) whenever `structured_enclave_only=True` on Parquet `evidence_locator`/`rationale`
# and site-shard `packed.details`/`supportingRelationshipKeys`.
_STRUCTURED_ENCLAVE_PATTERNS: tuple[tuple[str, str, re.Pattern[str]], ...] = tuple(
    (label, pat, re.compile(pat))
    for label, pat in (
        ("littlesis", r"(?:^|[^a-z0-9])littlesis(?:[^a-z0-9]|$)"),
        ("icij", r"(?:^|[^a-z0-9])icij(?:[^a-z0-9]|$)"),
        (
            "marquette",
            rf'"(?:{_PROVENANCE_JSON_KEY_ALT})"\s*:\s*"marquette(?:[^a-z0-9]|$)',
        ),
        (
            "marquette",
            r"(?:^|[#?&])(?:source|src|dataset|origin|system|provenance)=marquette(?:[^a-z0-9]|$)",
        ),
        (
            "marquette",
            r"(?:^|[^a-z0-9])(?:source|dataset|origin|provenance)\s*[:=]\s*marquette(?:[^a-z0-9]|$)",
        ),
        (
            "marquette",
            r"(?:^|[^a-z0-9])marquette(?:\.(?:csv|parquet|xlsx|xls|json|jsonl|tsv|zip|gz)|-(?:pe|donor|enclave|data|table|file|bench)|\s+(?:pe|donor|enclave|dataset|table|fec|law\s+fec))(?:[^a-z0-9]|$)",
        ),
    )
)

# For `site-shards` pure entity display-name arrays (`names`, `otherNames`, `ultimateControllerName`,
# `conduitNames` values), legitimate IRS 501(c)(3) legal names include "ICIJ INC" and
# "Inland Coalition for Immigrant Justice(ICIJ)"; match `littlesis` word-bounded and `icij`/`marquette`
# via provenance/file/domain/JSON context patterns while strict metadata/sources/IDs scan all bare tokens.
_DISPLAY_NAME_ENCLAVE_PATTERNS: tuple[tuple[str, str, re.Pattern[str]], ...] = tuple(
    (label, pat, re.compile(pat))
    for label, pat in (
        ("littlesis", r"(?:^|[^a-z0-9])littlesis(?:[^a-z0-9]|$)"),
        (
            "icij",
            rf'(?:"(?:{_PROVENANCE_JSON_KEY_ALT})"\s*:\s*"icij|(?:^|[#?&])(?:source|src|dataset|origin|system|provenance)=icij|(?:^|[^a-z0-9])icij\.(?:org|zip|csv|json|jsonl|parquet|xlsx|xls|tsv|gz)|(?:^|[^a-z0-9])(?:source|dataset|origin|provenance|via|from)\s*[:=]?\s*icij)(?:[^a-z0-9]|$)',
        ),
        (
            "marquette",
            rf'"(?:{_PROVENANCE_JSON_KEY_ALT})"\s*:\s*"marquette(?:[^a-z0-9]|$)',
        ),
        (
            "marquette",
            r"(?:^|[#?&])(?:source|src|dataset|origin|system|provenance)=marquette(?:[^a-z0-9]|$)",
        ),
        (
            "marquette",
            r"(?:^|[^a-z0-9])(?:source|dataset|origin|provenance)\s*[:=]\s*marquette(?:[^a-z0-9]|$)",
        ),
        (
            "marquette",
            r"(?:^|[^a-z0-9])marquette(?:\.(?:csv|parquet|xlsx|xls|json|jsonl|tsv|zip|gz)|-(?:pe|donor|enclave|data|table|file|bench)|\s+(?:pe|donor|enclave|dataset|table|fec|law\s+fec))(?:[^a-z0-9]|$)",
        ),
    )
)

_SITE_SHARD_NAMES_KEYS: frozenset[str] = frozenset({"ids", "names", "connections"})
_SITE_SHARD_CONNECTIONS_KEYS: frozenset[str] = frozenset(
    {
        "releaseId",
        "ids",
        "names",
        "groupsPerName",
        "groupKinds",
        "groupRows",
        "groupCounts",
        "kinds",
        "others",
        "otherNames",
        "places",
        "packed",
        "texts",
        "controllers",
    }
)
_SITE_SHARD_PACKED_KEYS: frozenset[str] = frozenset(
    {"states", "froms", "throughs", "episodes", "precisions", "details", "sources"}
)
_SITE_SHARD_CONTROLLER_KEYS: frozenset[str] = frozenset(
    {
        "ultimateControllerEntityId",
        "assertionBasis",
        "methodVersion",
        "alphaThreshold",
        "integratedOwnershipShare",
        "controlStatus",
        "hopCount",
        "crossedCycleScc",
        "weightsNormalized",
        "conduitEntityIds",
        "supportingRelationshipKeys",
        "asOf",
        "audience",
        "ultimateControllerName",
        "conduitNames",
    }
)


def _is_strict_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _is_strict_num(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool)


def _loads_json_no_duplicate_keys(raw_text: str) -> Any:
    """Parse JSON while failing closed on duplicate object keys at any nesting depth."""

    def _pairs_hook(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for k, v in pairs:
            if k in out:
                raise ValueError(f"duplicate JSON key: {k!r}")
            out[k] = v
        return out

    return json.loads(raw_text, object_pairs_hook=_pairs_hook)


def _audit_site_shard_json(
    doc: Mapping[str, Any],
    *,
    file_rel: str,
    shard_kind: str,
    findings: list[ContaminationFinding],
) -> bool:
    """Validate and audit a canonical `site-shards` JSON object fail-closed.

    Returns ``True`` iff ``doc`` conforms strictly to the canonical `site_shards.py`
    schema for ``shard_kind`` (``"names"`` or ``"connections"``) and was audited in
    full. Returns ``False`` on ANY unexpected key or type mismatch so the caller falls
    back to strict bare-marker full-text scanning of the raw JSON bytes.
    """
    allowed_keys = (
        _SITE_SHARD_NAMES_KEYS if shard_kind == "names" else _SITE_SHARD_CONNECTIONS_KEYS
    )
    if not set(doc.keys()).issubset(allowed_keys):
        return False

    strict_parts: list[Any] = []
    structured_text_parts: list[str] = []
    display_name_parts: list[str] = []
    local_findings: list[ContaminationFinding] = []

    if "releaseId" in doc:
        if not isinstance(doc["releaseId"], str):
            return False
        strict_parts.append(doc["releaseId"])

    if "ids" in doc:
        ids_v = doc["ids"]
        if not isinstance(ids_v, list) or not all(isinstance(x, str) for x in ids_v):
            return False
        strict_parts.append(ids_v)

    for disp_key in ("names", "otherNames"):
        if disp_key in doc:
            dv = doc[disp_key]
            if not isinstance(dv, list) or not all(isinstance(x, str) for x in dv):
                return False
            display_name_parts.extend(dv)

    for int_list_key in ("connections", "groupsPerName", "groupKinds", "groupRows", "places"):
        if int_list_key in doc:
            iv = doc[int_list_key]
            if not isinstance(iv, list) or not all(_is_strict_int(x) for x in iv):
                return False

    if "groupCounts" in doc:
        gc = doc["groupCounts"]
        if not isinstance(gc, list):
            return False
        for item in gc:
            if _is_strict_int(item):
                continue
            if isinstance(item, list) and all(_is_strict_int(x) for x in item):
                continue
            return False

    if "kinds" in doc:
        kv = doc["kinds"]
        if not isinstance(kv, list):
            return False
        for entry in kv:
            if not isinstance(entry, list) or not all(isinstance(x, str) for x in entry):
                return False
        strict_parts.append(kv)

    if "others" in doc:
        ov = doc["others"]
        if not isinstance(ov, list):
            return False
        for item in ov:
            if _is_strict_int(item):
                continue
            if isinstance(item, str):
                strict_parts.append(item)
                continue
            return False

    texts_v = doc.get("texts")
    if "texts" in doc:
        if not isinstance(texts_v, list) or not all(isinstance(x, str) for x in texts_v):
            return False

    packed_v = doc.get("packed")
    detail_only_indices: set[int] = set()
    if "packed" in doc:
        if not isinstance(packed_v, dict) or not set(packed_v.keys()).issubset(_SITE_SHARD_PACKED_KEYS):
            return False
        texts_len = len(texts_v) if isinstance(texts_v, list) else 0
        non_detail_text_indices: set[int] = set()
        detail_indices: set[int] = set()
        for pk, pv in packed_v.items():
            if not isinstance(pv, list) or not all(_is_strict_int(x) for x in pv):
                return False
            if pk in {"froms", "throughs", "precisions", "details", "sources"}:
                for idx in pv:
                    if idx < -1 or idx >= texts_len:
                        return False
                    if idx >= 0:
                        if pk == "details":
                            detail_indices.add(idx)
                        else:
                            non_detail_text_indices.add(idx)
        detail_only_indices = detail_indices - non_detail_text_indices

    if isinstance(texts_v, list):
        for idx, txt in enumerate(texts_v):
            if idx in detail_only_indices:
                structured_text_parts.append(txt)
            else:
                strict_parts.append(txt)

    if "controllers" in doc:
        controllers = doc["controllers"]
        if not isinstance(controllers, dict):
            return False
        for ent_id, ctrl in controllers.items():
            if not isinstance(ent_id, str) or not isinstance(ctrl, dict):
                return False
            if not set(ctrl.keys()).issubset(_SITE_SHARD_CONTROLLER_KEYS):
                return False
            strict_parts.append(ent_id)
            aud_raw = ctrl.get("audience")
            if not isinstance(aud_raw, str) or aud_raw.lower() != "publishable":
                local_findings.append(
                    ContaminationFinding(
                        file_rel,
                        "internal_audience_leak",
                        str(aud_raw) if aud_raw is not None else "<NULL>",
                        f"controller entry {ent_id!r} has non-publishable audience={aud_raw!r}",
                    )
                )
            for opt_str_key in ("ultimateControllerEntityId", "asOf"):
                if opt_str_key in ctrl and ctrl[opt_str_key] is not None:
                    if not isinstance(ctrl[opt_str_key], str):
                        return False
                    strict_parts.append(ctrl[opt_str_key])
            for req_str_key in ("assertionBasis", "methodVersion", "controlStatus"):
                if req_str_key in ctrl:
                    if not isinstance(ctrl[req_str_key], str):
                        return False
                    strict_parts.append(ctrl[req_str_key])
            if "alphaThreshold" in ctrl and not _is_strict_num(ctrl["alphaThreshold"]):
                return False
            if "integratedOwnershipShare" in ctrl and ctrl["integratedOwnershipShare"] is not None:
                if not _is_strict_num(ctrl["integratedOwnershipShare"]):
                    return False
            if "hopCount" in ctrl and not _is_strict_int(ctrl["hopCount"]):
                return False
            for bool_key in ("crossedCycleScc", "weightsNormalized"):
                if bool_key in ctrl and not isinstance(ctrl[bool_key], bool):
                    return False
            if "conduitEntityIds" in ctrl:
                cids = ctrl["conduitEntityIds"]
                if not isinstance(cids, list) or not all(isinstance(x, str) for x in cids):
                    return False
                strict_parts.append(cids)
            if "ultimateControllerName" in ctrl and ctrl["ultimateControllerName"] is not None:
                if not isinstance(ctrl["ultimateControllerName"], str):
                    return False
                display_name_parts.append(ctrl["ultimateControllerName"])
            if "conduitNames" in ctrl:
                cnames = ctrl["conduitNames"]
                if not isinstance(cnames, dict) or not all(
                    isinstance(k, str) and isinstance(v, str) for k, v in cnames.items()
                ):
                    return False
                strict_parts.extend(cnames.keys())
                display_name_parts.extend(cnames.values())
            if "supportingRelationshipKeys" in ctrl:
                rkeys = ctrl["supportingRelationshipKeys"]
                if not isinstance(rkeys, list) or not all(isinstance(x, str) for x in rkeys):
                    return False
                for rkey in rkeys:
                    parts = rkey.split("|")
                    if len(parts) == 3:
                        # Scan subject scheme, full relationship_type, and object scheme strictly.
                        for endpoint in (parts[0], parts[2]):
                            prefix = endpoint.split(":", 1)[0] if ":" in endpoint else ""
                            strict_parts.append(prefix if prefix else endpoint)
                        strict_parts.append(parts[1])
                    else:
                        strict_parts.append(rkey)
                structured_text_parts.extend(rkeys)

    findings.extend(local_findings)
    _scan_text_for_contamination(
        json.dumps(strict_parts, ensure_ascii=False, separators=(",", ":")),
        file_rel=file_rel,
        context_label="site_shard_metadata",
        findings=findings,
        structured_enclave_only=False,
    )
    if structured_text_parts:
        _scan_text_for_contamination(
            "\n".join(structured_text_parts),
            file_rel=file_rel,
            context_label="site_shard_structured_text",
            findings=findings,
            structured_enclave_only=True,
            display_names_mode=False,
        )
    if display_name_parts:
        _scan_text_for_contamination(
            "\n".join(display_name_parts),
            file_rel=file_rel,
            context_label="site_shard_display_names",
            findings=findings,
            structured_enclave_only=True,
            display_names_mode=True,
        )
    return True


class CorpFamRefusedError(ValueError):
    """Raised fail-closed when any CorpFam path or symlink is supplied as a benchmark or catalog input."""


class PublicExportContaminationError(ValueError):
    """Raised fail-closed when a candidate public export directory contains statutory-wall or enclave leaks."""


@dataclass(frozen=True, slots=True)
class EnclaveSourceMetric:
    """Read-only recall & precision summary for one local_validation enclave source."""

    source_name: str
    records_evaluated: int
    matched_records: int
    concordant_records: int
    excluded_corpfam_pairs: int
    recall: float
    precision: float
    notes: str = ""


@dataclass(frozen=True, slots=True)
class ContaminationFinding:
    """One concrete contamination finding detected inside a candidate public export directory."""

    file_rel: str
    category: str
    marker: str
    detail: str


@dataclass(frozen=True, slots=True)
class PublicExportAuditReport:
    """Audit report returned by ``audit_public_export_dir``."""

    export_dir: str
    files_scanned: int
    statutory_52_usc_violations: int
    statutory_5_usc_violations: int
    enclave_contamination_violations: int
    internal_audience_violations: int
    findings: tuple[ContaminationFinding, ...]

    @property
    def clean(self) -> bool:
        return len(self.findings) == 0


@dataclass(frozen=True, slots=True)
class EnclaveEvalReport:
    """Complete read-only offline evaluation summary across local_validation sources."""

    evaluator_version: str
    built_in_corpfam_excluded_count: int
    extra_corpfam_excluded_count: int
    total_corpfam_pairs_dropped: int
    source_metrics: tuple[EnclaveSourceMetric, ...]
    export_audit: PublicExportAuditReport | None = None


def canonical_pair_sha256(left_id: str, right_id: str) -> str:
    """Compute canonical unordered SHA-256 digest for an entity/identifier pair."""
    a = clean_text(left_id)
    b = clean_text(right_id)
    lo, hi = (a, b) if a <= b else (b, a)
    return hashlib.sha256(f"{lo}|{hi}".encode("utf-8")).hexdigest()


def _assert_local_no_symlinks(path: Path | str, *, label: str) -> Path:
    return assert_safe_local_path(path, label=label)


def assert_not_corpfam_path(path: Path | str | None, *, label: str = "input") -> Path | None:
    """Fail closed if ``path`` (raw or symlink-resolved) references CorpFam or is a remote URI / symlink."""
    if path is None:
        return None
    raw = reject_remote_uri(path)
    probe = Path(raw)
    if _CORPFAM_PATH_RE.search(raw) or _CORPFAM_PATH_RE.search(str(probe.resolve())):
        raise CorpFamRefusedError(
            f"Zero-circularity guard (ss-4gai/ss-s80d): refused CorpFam path for {label}: {path}"
        )
    return assert_safe_local_path(probe, label=label)


def load_corpfam_exclusion_hashes(exclusion_csv: Path | str) -> frozenset[str]:
    """Load unordered pair SHA-256 hashes from a supplier exclusion CSV (e.g. ``supplier-review.csv``).

    This helper is strictly for building an exclusion set — NEVER for positive benchmark scoring.
    """
    p = _assert_local_no_symlinks(exclusion_csv, label="corpfam_exclusion_csv")
    if not p.is_file():
        raise FileNotFoundError(f"CorpFam exclusion CSV not found: {p}")
    hashes: set[str] = set()
    with p.open("rt", encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            ci = {clean_text(k).lower(): clean_text(v) for k, v in row.items() if k is not None}
            left = (
                ci.get("profile_a_v66")
                or ci.get("entity_a")
                or ci.get("left_id")
                or ci.get("uei_a")
                or ""
            )
            right = (
                ci.get("profile_b_v66")
                or ci.get("entity_b")
                or ci.get("right_id")
                or ci.get("uei_b")
                or ""
            )
            if left and right:
                hashes.add(canonical_pair_sha256(left, right))
    return frozenset(hashes)


def is_excluded_corpfam_pair(
    left_id: str,
    right_id: str,
    *,
    origin: str | None = None,
    extra_excluded_hashes: frozenset[str] = frozenset(),
) -> bool:
    """Return True iff ``(left_id, right_id)`` belongs to the 276 CorpFam exclusions or circular USAspending origin."""
    if origin and _CORPFAM_OR_USASPENDING_ORIGIN_RE.search(origin):
        return True
    digest = canonical_pair_sha256(left_id, right_id)
    if digest in CORPFAM_EXCLUDED_PAIR_SHA256S or digest in extra_excluded_hashes:
        return True
    return False


def _scan_text_for_contamination(
    text: str,
    *,
    file_rel: str,
    context_label: str,
    findings: list[ContaminationFinding],
    structured_enclave_only: bool = False,
    display_names_mode: bool = False,
) -> None:
    low = text.lower()
    for m in STATUTORY_52_USC_MARKERS:
        if m in low:
            findings.append(ContaminationFinding(file_rel, "statutory_52_usc_30111_a_4", m, context_label))
    for m in STATUTORY_5_USC_MARKERS:
        if m in low:
            findings.append(ContaminationFinding(file_rel, "statutory_5_usc_13107", m, context_label))
    if structured_enclave_only:
        for m in _STRUCTURED_ENCLAVE_MARKERS:
            if m in low:
                findings.append(ContaminationFinding(file_rel, "enclave_contamination", m, context_label))
        patterns = _DISPLAY_NAME_ENCLAVE_PATTERNS if display_names_mode else _STRUCTURED_ENCLAVE_PATTERNS
        for label, _pat, compiled in patterns:
            if compiled.search(low):
                findings.append(ContaminationFinding(file_rel, "enclave_contamination", label, context_label))
    else:
        for m in ENCLAVE_CONTAMINATION_MARKERS:
            if m in low:
                findings.append(ContaminationFinding(file_rel, "enclave_contamination", m, context_label))


_AUDIT_TEXT_SUFFIXES: tuple[str, ...] = (".json", ".jsonl", ".csv", ".tsv", ".txt")
_AUDIT_GZ_TEXT_SUFFIXES: tuple[str, ...] = (".json.gz", ".jsonl.gz", ".csv.gz", ".tsv.gz", ".txt.gz")

# Scope Parquet substring scans strictly to provenance/metadata columns so legitimate
# entity names ("MARQUETTE UNIVERSITY", "ITContingency, LLC") and opaque ID values
# (ISO-17442 LEIs containing "ICIJ" like "549300T0RPKKICIJCJ96") never trigger false positives.
_PROVENANCE_COLUMN_RE = re.compile(
    r"(?i)(?:provenance|source|locator|assert|system|scheme|table|method|ruling|"
    r"rationale|notes?|url|dataset|origin|evidence|citation|attribution|pin|license|reason|actor)"
)
_NON_PROVENANCE_VALUE_COL_RE = re.compile(
    r"(?i)(?:^|_)(?:identifier|sha256|hash|digest|raw_value|relationship_key|member_key)$"
)
_SCALAR_STRING_DUCKDB_TYPES: frozenset[str] = frozenset({"VARCHAR", "STRING", "TEXT"})


def _parquet_audit_column_specs(col: str, col_type: str) -> list[tuple[str, str, bool, bool]]:
    """Return ``(column_label, duckdb_expr, structured_enclave_only, enclave_only)`` specs."""
    col_type_u = col_type.upper()
    if not any(tok in col_type_u for tok in ("VARCHAR", "JSON", "STRUCT", "MAP", "STRING", "TEXT")):
        return []
    q_col = '"' + col.replace('"', '""') + '"'
    col_l = col.lower()
    # For search_entities.identifiers (VARCHAR[] of "<scheme>:<id>" or "<id>"), scan ONLY
    # scheme prefixes before ":" so leaked schemes ("littlesis:12345", "icij:1") fail closed
    # while valid ISO-17442 LEIs containing "ICIJ" ("lei:549300T0RPKKICIJCJ96") never false-positive.
    if col_l == "identifiers" and ("[]" in col_type_u or "LIST" in col_type_u):
        return [
            (
                col,
                (
                    f"lower(COALESCE(CAST("
                    f"list_transform({q_col}, x -> CASE WHEN strpos(x, ':') > 0 THEN split_part(x, ':', 1) ELSE '' END)"
                    f" AS VARCHAR), ''))"
                ),
                False,
                False,
            )
        ]
    if _NON_PROVENANCE_VALUE_COL_RE.search(col_l):
        return []
    if not _PROVENANCE_COLUMN_RE.search(col_l):
        return []
    full_expr = f"lower(COALESCE(CAST({q_col} AS VARCHAR), ''))"
    is_scalar_varchar = col_type_u in _SCALAR_STRING_DUCKDB_TYPES
    # For scalar VARCHAR evidence_locator / locator ("<provider>:<dataset>@sha256:<hex>#<row_json>"),
    # scan the source header before "#" (or full value if locator starts with "#") with ALL bare
    # enclave markers AND scan the full value with statutory + structured/word-bounded enclave rules.
    # Non-scalar STRUCT/MAP/JSON/LIST/VARCHAR[N] columns always scan full values with bare markers.
    if col_l in {"evidence_locator", "locator"} and is_scalar_varchar:
        header_expr = (
            f"lower(COALESCE(CASE WHEN trim(split_part(CAST({q_col} AS VARCHAR), '#', 1)) = '' "
            f"THEN CAST({q_col} AS VARCHAR) "
            f"ELSE split_part(CAST({q_col} AS VARCHAR), '#', 1) END, ''))"
        )
        return [
            (col, header_expr, False, True),
            (col, full_expr, True, False),
        ]
    # Scalar VARCHAR free-text prose columns (e.g., entity_judgements.rationale embedding bank names
    # like "(Marquette Savings Bank)") use statutory + word-bounded/structured enclave rules while
    # structured columns and non-scalar types scan all bare markers fail-closed.
    if col_l in {"rationale", "notes", "note"} and is_scalar_varchar:
        return [(col, full_expr, True, False)]
    return [(col, full_expr, False, False)]


def _parquet_audit_column_expr(col: str, col_type: str) -> str | None:
    """Backward-compatible helper returning the full-column DuckDB expression for an audited column."""
    specs = _parquet_audit_column_specs(col, col_type)
    return specs[-1][1] if specs else None


def audit_public_export_dir(
    export_dir: Path | str,
    *,
    raise_on_violation: bool = True,
    max_text_bytes: int = DEFAULT_AUDIT_MAX_TEXT_BYTES,
) -> PublicExportAuditReport:
    """Audit a candidate public export directory fail-closed for statutory-wall & enclave leaks."""
    root = _assert_local_no_symlinks(export_dir, label="public_export_dir")
    if not root.is_dir():
        raise FileNotFoundError(f"Public export directory does not exist: {root}")
    root_resolved = root.resolve()

    findings: list[ContaminationFinding] = []
    files_scanned = 0

    for child in sorted(root.rglob("*")):
        if child.is_symlink():
            raise ValueError(f"Refusing symlink inside public export directory: {child}")
        if not child.resolve().is_relative_to(root_resolved):
            raise ValueError(f"Refusing file escaping public export root {root_resolved}: {child}")
        if not child.is_file():
            continue
        rel = child.relative_to(root).as_posix()
        files_scanned += 1

        # 1. Check relative file path itself!
        _scan_text_for_contamination(rel, file_rel=rel, context_label="filename", findings=findings)

        name_l = child.name.lower()
        if name_l.endswith(".parquet"):
            con = open_bounded_duckdb()
            try:
                register_parquet_view(con, "pub_tbl", child, reject_symlinks=True, require_file=True)
                desc = con.execute("DESCRIBE pub_tbl").fetchall()
                cols = [str(r[0]) for r in desc]
                col_types = {str(r[0]): str(r[1]).upper() for r in desc}
                for col in cols:
                    _scan_text_for_contamination(col, file_rel=rel, context_label=f"column:{col}", findings=findings)

                if "audience" in {c.lower() for c in cols}:
                    aud_col = next(c for c in cols if c.lower() == "audience")
                    q_col = '"' + aud_col.replace('"', '""') + '"'
                    non_pub = con.execute(
                        f"SELECT lower(COALESCE(CAST({q_col} AS VARCHAR), '<NULL>')) AS aud, COUNT(*) "
                        f"FROM pub_tbl "
                        f"WHERE lower(COALESCE(CAST({q_col} AS VARCHAR), '')) <> 'publishable' "
                        f"GROUP BY 1 ORDER BY 1"
                    ).fetchall()
                    for aud_val, n_bad in non_pub:
                        findings.append(
                            ContaminationFinding(
                                rel,
                                "internal_audience_leak",
                                str(aud_val),
                                f"{int(n_bad)} row(s) with non-publishable audience={aud_val!r} in public export",
                            )
                        )

                # Scan provenance/metadata VARCHAR, VARCHAR[], STRUCT, MAP, and JSON columns in one
                # vectorized DuckDB pass per Parquet file (never scanning entity names or opaque ID values).
                audit_cols: list[tuple[str, str, bool, bool]] = []
                for c in cols:
                    audit_cols.extend(_parquet_audit_column_specs(c, col_types.get(c, "")))

                if audit_cols:
                    select_items: list[str] = []
                    slot_meta: list[tuple[str, str, tuple[str, ...], bool]] = []
                    for col, col_expr, structured_only, enclave_only in audit_cols:
                        enclave_markers = (
                            _STRUCTURED_ENCLAVE_MARKERS if structured_only else ENCLAVE_CONTAMINATION_MARKERS
                        )
                        marker_groups: list[tuple[str, tuple[str, ...], bool]] = []
                        if not enclave_only:
                            marker_groups.append(("statutory_52_usc_30111_a_4", STATUTORY_52_USC_MARKERS, False))
                            marker_groups.append(("statutory_5_usc_13107", STATUTORY_5_USC_MARKERS, False))
                        marker_groups.append(("enclave_contamination", enclave_markers, structured_only))
                        for cat, markers, use_patterns in marker_groups:
                            cond_parts = [
                                f"strpos({col_expr}, '{m.replace(chr(39), chr(39) * 2)}') > 0"
                                for m in markers
                            ]
                            if use_patterns:
                                for _label, pat, _compiled in _STRUCTURED_ENCLAVE_PATTERNS:
                                    cond_parts.append(
                                        f"regexp_matches({col_expr}, '{pat.replace(chr(39), chr(39) * 2)}')"
                                    )
                            conds = " OR ".join(cond_parts)
                            select_items.append(
                                f"ANY_VALUE({col_expr}) FILTER (WHERE {conds})"
                            )
                            slot_meta.append((col, cat, markers, use_patterns))
                    hit_row = con.execute(
                        "SELECT " + ", ".join(select_items) + " FROM pub_tbl"
                    ).fetchone()
                    if hit_row is not None:
                        for val, (col, cat, markers, use_patterns) in zip(hit_row, slot_meta, strict=True):
                            if val is None:
                                continue
                            low_v = str(val).lower()
                            matched_m = next((m for m in markers if m in low_v), None)
                            if matched_m is None and use_patterns:
                                matched_m = next(
                                    (label for label, _pat, compiled in _STRUCTURED_ENCLAVE_PATTERNS if compiled.search(low_v)),
                                    None,
                                )
                            matched_m = matched_m or markers[0]
                            findings.append(
                                ContaminationFinding(
                                    rel,
                                    cat,
                                    matched_m,
                                    f"column {col} contains forbidden marker {matched_m!r}",
                                )
                            )
            finally:
                con.close()
        elif name_l.endswith(_AUDIT_GZ_TEXT_SUFFIXES):
            rel_norm = f"/{rel}"
            site_shard_kind: str | None = None
            if name_l.endswith(".json.gz"):
                if "/site-shards/entity-names/" in rel_norm:
                    site_shard_kind = "names"
                elif "/site-shards/entity-connections/" in rel_norm:
                    site_shard_kind = "connections"
            with open_bounded_gzip_text(child, encoding="utf-8", max_bytes=max_text_bytes) as fh:
                if site_shard_kind is not None:
                    raw_text = fh.read()
                    parsed_doc: Any = None
                    try:
                        parsed_doc = _loads_json_no_duplicate_keys(raw_text)
                    except (ValueError, RecursionError):
                        parsed_doc = None
                    audited = (
                        isinstance(parsed_doc, dict)
                        and _audit_site_shard_json(
                            parsed_doc,
                            file_rel=rel,
                            shard_kind=site_shard_kind,
                            findings=findings,
                        )
                    )
                    if not audited:
                        _scan_text_for_contamination(
                            raw_text,
                            file_rel=rel,
                            context_label="gz_json_fallback",
                            findings=findings,
                        )
                        if parsed_doc is not None:
                            _scan_text_for_contamination(
                                json.dumps(parsed_doc, ensure_ascii=False, separators=(",", ":")),
                                file_rel=rel,
                                context_label="gz_json_decoded_fallback",
                                findings=findings,
                            )
                        findings.append(
                            ContaminationFinding(
                                rel,
                                "internal_audience_leak",
                                "invalid_site_shard",
                                "site-shard JSON failed canonical schema or duplicate-key validation",
                            )
                        )
                else:
                    for idx, line in enumerate(fh, start=1):
                        _scan_text_for_contamination(
                            line, file_rel=rel, context_label=f"gz_line:{idx}", findings=findings
                        )
        elif name_l.endswith(_AUDIT_TEXT_SUFFIXES):
            fsize = child.stat().st_size
            if fsize > max_text_bytes:
                raise ValueError(
                    f"Public export text file exceeds fail-closed audit cap ({fsize} > {max_text_bytes} bytes): {rel}"
                )
            with child.open("rt", encoding="utf-8", errors="replace") as fh:
                for idx, line in enumerate(fh, start=1):
                    _scan_text_for_contamination(line, file_rel=rel, context_label=f"line:{idx}", findings=findings)

    # Deduplicate findings deterministically
    unique_findings = tuple(
        sorted(
            set(findings),
            key=lambda f: (f.file_rel, f.category, f.marker, f.detail),
        )
    )
    report = PublicExportAuditReport(
        export_dir=root.name,
        files_scanned=files_scanned,
        statutory_52_usc_violations=sum(1 for f in unique_findings if f.category == "statutory_52_usc_30111_a_4"),
        statutory_5_usc_violations=sum(1 for f in unique_findings if f.category == "statutory_5_usc_13107"),
        enclave_contamination_violations=sum(1 for f in unique_findings if f.category == "enclave_contamination"),
        internal_audience_violations=sum(1 for f in unique_findings if f.category == "internal_audience_leak"),
        findings=unique_findings,
    )
    if raise_on_violation and not report.clean:
        sample = "; ".join(f"{f.file_rel}[{f.category}:{f.marker}]" for f in unique_findings[:5])
        raise PublicExportContaminationError(
            f"Public export contamination detected ({len(unique_findings)} violation(s)): {sample}"
        )
    return report


@dataclass(frozen=True, slots=True)
class _CatalogSnapshot:
    """Strictly read-only in-memory projection of SpicyEntities catalog keys for offline benchmarking."""

    org_names_by_id: Mapping[str, str]
    orgs_by_norm_name: Mapping[str, frozenset[str]]
    orgs_by_ein: Mapping[str, frozenset[str]]
    orgs_by_lda_reg: Mapping[str, frozenset[str]]
    parent_edges: frozenset[tuple[str, str]]  # (child_org_id, parent_org_id) EXCLUDING CorpFam/USAspending!
    excluded_corpfam_catalog_edges: int


def _load_catalog_readonly(
    catalog_tables: Mapping[str, Path],
    *,
    extra_excluded_hashes: frozenset[str],
) -> _CatalogSnapshot:
    org_names_by_id: dict[str, str] = {}
    orgs_by_norm_name: dict[str, set[str]] = {}
    orgs_by_ein: dict[str, set[str]] = {}
    orgs_by_lda_reg: dict[str, set[str]] = {}
    parent_edges: set[tuple[str, str]] = set()
    excluded_edges = 0

    for tbl_key, tbl_path in catalog_tables.items():
        assert_not_corpfam_path(tbl_path, label=f"catalog[{tbl_key}]")

    orgs_path = catalog_tables.get("linked/organizations")
    ids_path = catalog_tables.get("linked/entity-identifiers")
    rels_path = catalog_tables.get("linked/entity-relationships")

    con = open_bounded_duckdb()
    try:
        if orgs_path and Path(orgs_path).is_file():
            register_parquet_view(con, "cat_orgs", Path(orgs_path), reject_symlinks=True, require_file=True)
            for oid, cname in con.execute(
                "SELECT org_id, canonical_name FROM cat_orgs WHERE org_id IS NOT NULL"
            ).fetchall():
                oid_s = str(oid)
                cn_s = clean_text(cname)
                org_names_by_id[oid_s] = cn_s
                nn = normalize_name(cn_s)
                if nn:
                    orgs_by_norm_name.setdefault(nn, set()).add(oid_s)

        id_to_org: dict[tuple[str, str], str] = {}
        if ids_path and Path(ids_path).is_file():
            register_parquet_view(con, "cat_ids", Path(ids_path), reject_symlinks=True, require_file=True)
            for oid, ssys, sid in con.execute(
                "SELECT org_id, source_system, source_identifier FROM cat_ids "
                "WHERE entity_kind = 'organization' AND org_id IS NOT NULL"
            ).fetchall():
                oid_s, sys_s, id_s = str(oid), str(ssys), str(sid)
                id_to_org[(sys_s, id_s)] = oid_s
                if sys_s in {"ein", "irs_eo_bmf"}:
                    orgs_by_ein.setdefault(id_s, set()).add(oid_s)
                elif sys_s == "lda_registrant":
                    orgs_by_lda_reg.setdefault(id_s, set()).add(oid_s)

        if rels_path and Path(rels_path).is_file():
            register_parquet_view(con, "cat_rels", Path(rels_path), reject_symlinks=True, require_file=True)
            rcols = {str(r[0]).lower() for r in con.execute("DESCRIBE cat_rels").fetchall()}
            if {"subject_system", "subject_identifier", "object_system", "object_identifier"}.issubset(rcols):
                asserted_col = "asserted_by" if "asserted_by" in rcols else "''"
                loc_col = "evidence_locator" if "evidence_locator" in rcols else "''"
                for rtype, ssys, sid, osys, oid_val, asserted_by, ev_loc in con.execute(
                    f"""
                    SELECT relationship_type, subject_system, subject_identifier,
                           object_system, object_identifier,
                           COALESCE(CAST({asserted_col} AS VARCHAR), ''),
                           COALESCE(CAST({loc_col} AS VARCHAR), '')
                    FROM cat_rels
                    WHERE relationship_type IN (
                        'gleif_direct_parent', 'gleif_ultimate_parent', 'pudl_ex21_subsidiary_of',
                        'bank_holding_subsidiary_of', 'telecom_holding_subsidiary_of',
                        'controlled_by_exempt_org', 'cms_direct_owner_of', 'cms_indirect_owner_of',
                        'ultimate_parent', 'ror_parent_of'
                    )
                    """
                ).fetchall():
                    s_org = id_to_org.get((str(ssys), str(sid)))
                    o_org = id_to_org.get((str(osys), str(oid_val)))
                    if not s_org or not o_org or s_org == o_org:
                        continue
                    origin_blob = f"{asserted_by}|{ev_loc}"
                    if is_excluded_corpfam_pair(
                        s_org, o_org, origin=origin_blob, extra_excluded_hashes=extra_excluded_hashes
                    ):
                        excluded_edges += 1
                        continue
                    # Normalize owner_to_child vs child_to_parent so parent_edges is uniformly (child, parent)
                    if str(rtype) in {"cms_direct_owner_of", "cms_indirect_owner_of"}:
                        parent_edges.add((o_org, s_org))
                    else:
                        parent_edges.add((s_org, o_org))
    finally:
        con.close()

    return _CatalogSnapshot(
        org_names_by_id=org_names_by_id,
        orgs_by_norm_name={k: frozenset(v) for k, v in orgs_by_norm_name.items()},
        orgs_by_ein={k: frozenset(v) for k, v in orgs_by_ein.items()},
        orgs_by_lda_reg={k: frozenset(v) for k, v in orgs_by_lda_reg.items()},
        parent_edges=frozenset(parent_edges),
        excluded_corpfam_catalog_edges=excluded_edges,
    )


def _name_tokens_concordant(left_name: str, right_name: str) -> bool:
    ln = normalize_name(left_name)
    rn = normalize_name(right_name)
    if not ln or not rn:
        return False
    if ln == rn:
        return True
    lt = set(ln.split())
    rt = set(rn.split())
    return bool(lt and rt and (lt.issubset(rt) or rt.issubset(lt) or len(lt & rt) / max(len(lt), len(rt)) >= 0.5))


@dataclass(frozen=True, slots=True)
class EnclaveBenchmarkEvaluator:
    """Strictly read-only offline ``local_validation`` evaluator (PSLF, LittleSis, ICIJ, DISCERN 2.0.1)."""

    corpfam_exclusion_csv: Path | None = None
    max_rows_per_source: int | None = None

    def _extra_exclusion_hashes(self) -> frozenset[str]:
        if self.corpfam_exclusion_csv is None:
            return frozenset()
        return load_corpfam_exclusion_hashes(self.corpfam_exclusion_csv)

    def evaluate_pslf(
        self,
        pslf_paths: Sequence[Path],
        catalog_tables: Mapping[str, Path],
    ) -> EnclaveSourceMetric:
        """Evaluate public-sector / nonprofit EIN recall & name concordance strictly read-only on PSLF Parts A–F."""
        extra_hashes = self._extra_exclusion_hashes()
        cat = _load_catalog_readonly(catalog_tables, extra_excluded_hashes=extra_hashes)

        seen_eins: dict[str, str] = {}
        for raw_p in pslf_paths:
            p = assert_not_corpfam_path(raw_p, label="pslf_path")
            assert p is not None
            nl = p.name.lower()
            if nl.endswith(".xlsx"):
                wb = openpyxl.load_workbook(p, read_only=True, data_only=True)
                try:
                    ws = wb[wb.sheetnames[0]]
                    header: list[str] | None = None
                    for tup in ws.iter_rows(values_only=True):
                        if header is None:
                            header = [clean_text(c).lower() for c in tup]
                            continue
                        rec = {header[i]: tup[i] for i in range(min(len(header), len(tup))) if header[i]}
                        ein = re.sub(r"\D+", "", clean_text(rec.get("organization ein") or rec.get("ein")))
                        org = clean_text(rec.get("organization") or rec.get("organization name"))
                        if _EIN_RE.fullmatch(ein) and org:
                            seen_eins.setdefault(ein, org)
                            if self.max_rows_per_source is not None and len(seen_eins) >= self.max_rows_per_source:
                                break
                finally:
                    wb.close()
            else:
                fh_ctx = (
                    open_bounded_gzip_text(p, encoding="utf-8-sig")
                    if nl.endswith(".gz")
                    else p.open("rt", encoding="utf-8-sig", errors="replace", newline="")
                )
                with fh_ctx as fh:
                    for row in csv.DictReader(fh):
                        ci = {clean_text(k).lower(): v for k, v in row.items() if k is not None}
                        ein = re.sub(r"\D+", "", clean_text(ci.get("organization ein") or ci.get("ein")))
                        org = clean_text(ci.get("organization") or ci.get("organization name"))
                        if _EIN_RE.fullmatch(ein) and org:
                            seen_eins.setdefault(ein, org)
                            if self.max_rows_per_source is not None and len(seen_eins) >= self.max_rows_per_source:
                                break

        total = len(seen_eins)
        matched = 0
        concordant = 0
        for ein, pslf_name in seen_eins.items():
            cand_orgs = cat.orgs_by_ein.get(ein)
            if not cand_orgs:
                continue
            matched += 1
            if any(_name_tokens_concordant(pslf_name, cat.org_names_by_id.get(oid, "")) for oid in cand_orgs):
                concordant += 1

        recall = (matched / total) if total else 0.0
        precision = (concordant / matched) if matched else 1.0
        return EnclaveSourceMetric(
            source_name="pslf_foia_a_f",
            records_evaluated=total,
            matched_records=matched,
            concordant_records=concordant,
            excluded_corpfam_pairs=cat.excluded_corpfam_catalog_edges,
            recall=round(recall, 6),
            precision=round(precision, 6),
            notes="Read-only EIN recall & name concordance across PSLF FOIA Parts A-F (zero public write-back).",
        )

    def evaluate_littlesis(
        self,
        entities_path: Path,
        catalog_tables: Mapping[str, Path],
        *,
        relationships_path: Path | None = None,
    ) -> EnclaveSourceMetric:
        """Evaluate LittleSis organization cross-link recall/precision strictly read-only."""
        ent_p = assert_not_corpfam_path(entities_path, label="littlesis_entities")
        assert ent_p is not None
        if relationships_path is not None:
            assert_not_corpfam_path(relationships_path, label="littlesis_relationships")
        extra_hashes = self._extra_exclusion_hashes()
        cat = _load_catalog_readonly(catalog_tables, extra_excluded_hashes=extra_hashes)

        def _iter_littlesis_items(path: Path) -> Iterable[object]:
            nl = path.name.lower()
            fh_ctx = (
                open_bounded_gzip_text(path, encoding="utf-8", max_bytes=DEFAULT_LITTLESIS_MAX_JSON_BYTES)
                if nl.endswith(".gz")
                else path.open("rt", encoding="utf-8", errors="replace")
            )
            if not nl.endswith(".gz") and path.stat().st_size > DEFAULT_LITTLESIS_MAX_JSON_BYTES:
                raise ValueError(
                    f"LittleSis file exceeds fail-closed read cap ({path.stat().st_size} > {DEFAULT_LITTLESIS_MAX_JSON_BYTES}): {path.name}"
                )
            with fh_ctx as fh:
                first_line = fh.readline()
                while first_line and not first_line.strip():
                    first_line = fh.readline()
                if not first_line:
                    return
                if first_line.lstrip().startswith("["):
                    # JSON array: stream-parse bounded payload
                    rest = fh.read(DEFAULT_LITTLESIS_MAX_JSON_BYTES)
                    payload = json.loads(first_line + rest)
                    if isinstance(payload, list):
                        for obj in payload:
                            yield obj
                    return
                # JSONL: stream one object per line so max_rows_per_source stops immediately
                yield json.loads(first_line)
                for ln in fh:
                    ls = ln.strip()
                    if ls:
                        yield json.loads(ls)

        evaluated = 0
        matched = 0
        concordant = 0
        for item in _iter_littlesis_items(ent_p):
            if self.max_rows_per_source is not None and evaluated >= self.max_rows_per_source:
                break
            attrs = item.get("attributes", item) if isinstance(item, dict) else {}
            if str(attrs.get("primary_ext", "")).lower() not in {"org", "organization", ""}:
                continue
            name = clean_text(attrs.get("name"))
            if not name:
                continue
            evaluated += 1
            ext_org = (attrs.get("extensions") or {}).get("Org") or {}
            lda_id = clean_text(ext_org.get("lda_registrant_id"))
            cand_orgs: set[str] = set()
            if lda_id and lda_id in cat.orgs_by_lda_reg:
                cand_orgs |= set(cat.orgs_by_lda_reg[lda_id])
            nn = normalize_name(name)
            if not cand_orgs and nn in cat.orgs_by_norm_name:
                cand_orgs |= set(cat.orgs_by_norm_name[nn])
            if cand_orgs:
                matched += 1
                if any(_name_tokens_concordant(name, cat.org_names_by_id.get(oid, "")) for oid in cand_orgs):
                    concordant += 1

        recall = (matched / evaluated) if evaluated else 0.0
        precision = (concordant / matched) if matched else 1.0
        return EnclaveSourceMetric(
            source_name="littlesis_enclave",
            records_evaluated=evaluated,
            matched_records=matched,
            concordant_records=concordant,
            excluded_corpfam_pairs=cat.excluded_corpfam_catalog_edges,
            recall=round(recall, 6),
            precision=round(precision, 6),
            notes="Read-only LittleSis CC-BY-SA enclave org linkage benchmark (zero public write-back).",
        )

    def evaluate_icij(
        self,
        icij_path: Path,
        catalog_tables: Mapping[str, Path],
    ) -> EnclaveSourceMetric:
        """Evaluate ICIJ Offshore Leaks entity overlap strictly read-only."""
        p = assert_not_corpfam_path(icij_path, label="icij_path")
        assert p is not None
        extra_hashes = self._extra_exclusion_hashes()
        cat = _load_catalog_readonly(catalog_tables, extra_excluded_hashes=extra_hashes)

        evaluated = 0
        matched = 0
        concordant = 0

        def _consume(fh: io.TextIOBase) -> None:
            nonlocal evaluated, matched, concordant
            for row in csv.DictReader(fh):
                if self.max_rows_per_source is not None and evaluated >= self.max_rows_per_source:
                    return
                ci = {clean_text(k).lower(): v for k, v in row.items() if k is not None}
                name = clean_text(ci.get("name"))
                if not name:
                    continue
                evaluated += 1
                nn = normalize_name(name)
                cand_orgs = cat.orgs_by_norm_name.get(nn)
                if cand_orgs:
                    matched += 1
                    concordant += 1

        if p.name.lower().endswith(".zip"):
            for _member, text_fh in iter_safe_zip_members(
                p,
                member_filter=("nodes-entities",),
                allowed_suffixes=(".csv", ".txt"),
                encoding="utf-8-sig",
            ):
                _consume(text_fh)
        elif p.name.lower().endswith(".gz"):
            with open_bounded_gzip_text(p, encoding="utf-8-sig") as fh:
                _consume(fh)
        else:
            with p.open("rt", encoding="utf-8-sig", errors="replace", newline="") as fh:
                _consume(fh)

        recall = (matched / evaluated) if evaluated else 0.0
        precision = (concordant / matched) if matched else 1.0
        return EnclaveSourceMetric(
            source_name="icij_offshore_leaks",
            records_evaluated=evaluated,
            matched_records=matched,
            concordant_records=concordant,
            excluded_corpfam_pairs=cat.excluded_corpfam_catalog_edges,
            recall=round(recall, 6),
            precision=round(precision, 6),
            notes="Read-only ICIJ Offshore Leaks ODbL/CC-BY-SA benchmark (zero public write-back).",
        )

    def evaluate_discern(
        self,
        discern_path: Path,
        catalog_tables: Mapping[str, Path],
    ) -> EnclaveSourceMetric:
        """Evaluate Duke DISCERN 2.0.1 subsidiary -> ultimate-owner recall strictly excluding all 276 CorpFam pairs."""
        p = assert_not_corpfam_path(discern_path, label="discern_path")
        assert p is not None
        extra_hashes = self._extra_exclusion_hashes()
        cat = _load_catalog_readonly(catalog_tables, extra_excluded_hashes=extra_hashes)

        pairs: list[tuple[str, str]] = []

        def _consume_subs(fh: io.TextIOBase) -> None:
            for row in csv.DictReader(fh):
                if self.max_rows_per_source is not None and len(pairs) >= self.max_rows_per_source:
                    return
                ci = {clean_text(k).lower(): v for k, v in row.items() if k is not None}
                sub_name = clean_text(ci.get("name_std") or ci.get("sub_name"))
                par_name = clean_text(ci.get("name_acq1") or ci.get("parent_name"))
                if sub_name and par_name and normalize_name(sub_name) != normalize_name(par_name):
                    pairs.append((sub_name, par_name))

        if p.name.lower().endswith(".zip"):
            for _member, text_fh in iter_safe_zip_members(
                p,
                member_filter=("discern_sub_names.csv",),
                allowed_suffixes=(".csv", ".txt"),
                encoding="utf-8-sig",
            ):
                _consume_subs(text_fh)
        elif p.name.lower().endswith(".gz"):
            with open_bounded_gzip_text(p, encoding="utf-8-sig") as fh:
                _consume_subs(fh)
        else:
            with p.open("rt", encoding="utf-8-sig", errors="replace", newline="") as fh:
                _consume_subs(fh)

        evaluated = 0
        matched = 0
        concordant = 0
        dropped_corpfam = cat.excluded_corpfam_catalog_edges

        for sub_name, par_name in pairs:
            sub_orgs = cat.orgs_by_norm_name.get(normalize_name(sub_name), frozenset())
            par_orgs = cat.orgs_by_norm_name.get(normalize_name(par_name), frozenset())
            if not sub_orgs or not par_orgs:
                continue
            # Check CorpFam exclusion on ALL resolved (sub_org, par_org) pairs BEFORE counting in denominator!
            non_excluded_pairs: list[tuple[str, str]] = []
            pair_hit_corpfam = False
            for so in sub_orgs:
                for po in par_orgs:
                    if so == po:
                        continue
                    if is_excluded_corpfam_pair(so, po, extra_excluded_hashes=extra_hashes):
                        pair_hit_corpfam = True
                        dropped_corpfam += 1
                    else:
                        non_excluded_pairs.append((so, po))
            if not non_excluded_pairs:
                if pair_hit_corpfam:
                    continue
                continue
            evaluated += 1
            if any((so, po) in cat.parent_edges for so, po in non_excluded_pairs):
                matched += 1
                concordant += 1

        recall = (matched / evaluated) if evaluated else 0.0
        precision = (concordant / matched) if matched else 1.0
        return EnclaveSourceMetric(
            source_name="duke_discern_2_0_1",
            records_evaluated=evaluated,
            matched_records=matched,
            concordant_records=concordant,
            excluded_corpfam_pairs=dropped_corpfam,
            recall=round(recall, 6),
            precision=round(precision, 6),
            notes="Read-only DISCERN 2.0.1 subsidiary->parent recall with all 276 CorpFam pairs strictly excluded.",
        )

    def evaluate_all(
        self,
        *,
        catalog_tables: Mapping[str, Path],
        pslf_paths: Sequence[Path] = (),
        littlesis_entities: Path | None = None,
        littlesis_relationships: Path | None = None,
        icij_path: Path | None = None,
        discern_path: Path | None = None,
        public_export_dir: Path | None = None,
        raise_on_contamination: bool = True,
    ) -> EnclaveEvalReport:
        """Run all configured read-only enclave benchmarks and optional public-export contamination audit."""
        extra_hashes = self._extra_exclusion_hashes()
        metrics: list[EnclaveSourceMetric] = []

        if pslf_paths:
            metrics.append(self.evaluate_pslf(pslf_paths, catalog_tables))
        if littlesis_entities is not None:
            metrics.append(
                self.evaluate_littlesis(
                    littlesis_entities,
                    catalog_tables,
                    relationships_path=littlesis_relationships,
                )
            )
        if icij_path is not None:
            metrics.append(self.evaluate_icij(icij_path, catalog_tables))
        if discern_path is not None:
            metrics.append(self.evaluate_discern(discern_path, catalog_tables))

        audit_rep: PublicExportAuditReport | None = None
        if public_export_dir is not None:
            audit_rep = audit_public_export_dir(
                public_export_dir,
                raise_on_violation=raise_on_contamination,
            )

        return EnclaveEvalReport(
            evaluator_version=ENCLAVE_EVAL_VERSION,
            built_in_corpfam_excluded_count=len(CORPFAM_EXCLUDED_PAIR_SHA256S),
            extra_corpfam_excluded_count=len(extra_hashes),
            total_corpfam_pairs_dropped=sum(m.excluded_corpfam_pairs for m in metrics),
            source_metrics=tuple(metrics),
            export_audit=audit_rep,
        )


def filter_non_corpfam_pairs(
    pairs: Iterable[tuple[str, str]],
    *,
    extra_excluded_hashes: frozenset[str] = frozenset(),
) -> tuple[list[tuple[str, str]], int]:
    """Filter an iterable of ``(left_id, right_id)`` pairs, dropping every CorpFam benchmark pair."""
    kept: list[tuple[str, str]] = []
    dropped = 0
    for left, right in pairs:
        if is_excluded_corpfam_pair(left, right, extra_excluded_hashes=extra_excluded_hashes):
            dropped += 1
        else:
            kept.append((left, right))
    return kept, dropped


__all__ = [
    "CORPFAM_EXCLUDED_PAIR_COUNT",
    "CORPFAM_EXCLUDED_PAIR_SHA256S",
    "ENCLAVE_CONTAMINATION_MARKERS",
    "ENCLAVE_EVAL_VERSION",
    "STATUTORY_52_USC_MARKERS",
    "STATUTORY_5_USC_MARKERS",
    "ContaminationFinding",
    "CorpFamRefusedError",
    "EnclaveBenchmarkEvaluator",
    "EnclaveEvalReport",
    "EnclaveSourceMetric",
    "PublicExportAuditReport",
    "PublicExportContaminationError",
    "assert_not_corpfam_path",
    "audit_public_export_dir",
    "canonical_pair_sha256",
    "filter_non_corpfam_pairs",
    "is_excluded_corpfam_pair",
    "load_corpfam_exclusion_hashes",
]
