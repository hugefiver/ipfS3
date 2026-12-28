# ipfS3

[English](README.md) · [简体中文](README.zh-CN.md) · **Esperanto**

S3-kongrua objekto-konserveja kluzo subtenata de IPFS (Kubo). Alŝutu kaj administru dosierojn per normaj S3-iloj (`aws cli`, SDK-oj, rclone), kaj legu neĉifritajn objektojn rekte per IPFS laŭ ilia CID.

[![CI](https://github.com/hugefiver/ipfS3/actions/workflows/ci.yml/badge.svg)](https://github.com/hugefiver/ipfS3/actions/workflows/ci.yml)
[![License: AAAPL](https://img.shields.io/badge/License-AAAPL-blue.svg)](LICENSE.md)

## Trajtoj

- **Norma S3-API** — Siteloj (buckets), objektoj, amasa forigo, `ListObjects` v1/v2, plurparta alŝuto (Multipart Upload), versiado, etikedado, sitela CORS kaj SigV4 (inkluzive de antaŭsubskribitaj GET/PUT).
- **[Kongrueco kun S3-klientoj](docs/client-compatibility.md)** — Kondiĉaj legoj kaj skriboj, HTTP-kapoj por kaŝmemoro kaj elŝutado, `GetObjectAttributes`, `UploadPartCopy` kaj elŝuto laŭ partnumero post kompletigo.
- **IPFS-denaska konservado** — Kubo konservas la enhavon kaj SQLite aŭ PostgreSQL la metadatumojn. La `ETag` de objekto estas ĝia CID. Legu neĉifritan dosieron per `ipfs cat <cid>` ĉe nodo, kiu havas aŭ povas akiri la blokojn.
- **Laŭvola ĉifrado** — Neĉifrita defaŭlte; subtenas fluantan AES-256-GCM-ĉifradon per SSE-S3 (`AES256`) kaj SSE-C, inkluzive de ĉifritaj bajto-intervalaj (Range) legoj.
- **Alirkontrolo kaj limigoj** — Sitelaj ACL-oj (`private`, `authenticated-read`, `public-read`, `public-read-write`), lokaj reguloj laŭ uzanto/sitelo/anonimulo, eksterretaj provizoraj seanco-akreditaĵoj, sitelaj spackvotoj kaj peto-rapidlimoj.
- **Alidirektado al IPFS-kluzo** — Laŭvole respondu al `GetObject` per `307 Temporary Redirect` al IPFS-HTTP-kluzo laŭ sitelo, prefikso, dosiernomo, uzanto aŭ anonima peto. Klientoj povas superregi tion per `X-IPFS3-Download-Gateway: prefer | require | proxy`.
- **Fora nesinkrona pinglado (Pinning)** — Nesinkrona savkopiado al Pinata, Filebase, fora Kubo RPC aŭ IPFS Cluster kun daŭro-limoj per reguloj aŭ etikedoj (`ipfs-s3:pin`, `ipfs-s3:duration`, `ipfs-s3:retain-until`).
- **[Nesinkrona pinglado ĉe la ĉefa nodo](docs/async-primary-pins.md)** — La kluzo povas konfirmi alŝuton tuj post ricevo de la CID kaj konservo de la metadatumoj. Ĝi poste pinglas la finan radikon. Malŝaltu periodan rubkolektadon de Kubo kaj uzu [kunordigitan prizorgadon](docs/repository-maintenance.md).
- **Vivciklo kaj tavoligo** — Eksvalidiĝo, purigo de nefinitaj plurpartaj alŝutoj, kaj transiro de `STANDARD` al `STANDARD_IA` sur laŭvola malvarma Kubo-nodo.
- **Importoj, ZIP-malpakado kaj dosierujaj CID-oj** — Nesinkronaj importoj per CID aŭ permeslistaj HTTPS-adresoj, servila ZIP-malpakado kun laŭvola UnixFS-dosieruja radiko, kaj laŭpeta UnixFS-dosieruja CID el `ListObjectsV2`.
- **Statika Pastebin** — Enkonstruita senservila retinterfaco en [`pastebin/`](pastebin/README.md) por publikigi tekston, dosierojn (kun samtempa plurparta alŝuto por grandaj dosieroj), klient-flanke ĉifritajn (E2EE) kundividojn kaj ZIP-dosierujojn.

## Oftaj operacioj per IPFS

Metu la sitelnomon en la URL-vojon kaj subskribu ĉiujn demandoparametrojn per S3 SigV4. La ekzemploj montras la HTTP-metodon kaj la celon. La gvidiloj priskribas la permesojn kaj petokorpojn.

| Tasko | Ekzempla peto |
| --- | --- |
| [Serĉi dosierojn aŭ antaŭrigardi grupan kopiadon aŭ movon](docs/file-management.md) | `GET /assets?ipfs3-search&prefix=site%2F&suffix=.html` |
| [Konservi ZIP-arkivon kaj ĝian enhavon en apartaj siteloj](docs/direct-zip.md) | `PUT /archives/release.zip?decompress-zip=site%2F&ipfs3-zip-target-bucket=assets` |
| [Konservi, kompari aŭ restarigi dosierujan momentfoton](docs/snapshots-and-migration.md) | `POST /assets?ipfs3-snapshot=save&prefix=site%2F` |
| [Sinkronigi aŭ migri dosierojn per CAR kaj manifesto](docs/snapshots-and-migration.md#synchronize-a-manifest) | `GET /assets?ipfs3-export=manifest&prefix=site%2F` |
| [Kontroli kopiojn, ripari objekton aŭ revarmigi version](docs/object-recovery.md) | `GET /assets/site/index.html?ipfs3-recovery` |

Per aparta Kubo-ŝlosilo vi povas [publikigi konservitan momentfoton en IPNS](docs/snapshots-and-migration.md#publish-a-retained-site). Publikigo estas defaŭlte malŝaltita.

## Rapida Komenco

### Docker Compose (loka / SQLite)

```bash
git clone https://github.com/hugefiver/ipfS3.git
cd ipfS3
cp .env.example .env
docker compose -f docker-compose.yml up -d --build --wait
curl -fsS http://127.0.0.1:9000/ready  # READY
```

Uzu izolitan evoluigan medion. La inkluzivita [`config.docker.toml`](config.docker.toml) uzas `test` / `test`. Compose disponigas la RPC-interfacon de Kubo ĉe la pordo 5001 de la gastiga sistemo. Tenu ĝin privata. Por uzi proprajn S3-akreditaĵojn, agordu `IPFS_S3_CONFIG_FILE` al TOML-dosiero kun viaj `[[auth.credentials]]` kaj antaŭ la unua alŝuto metu propran `IPFS_S3_MASTER_KEY` de 64 deksesumaj ciferoj en `.env`. Por ebligi Cloudflare Tunnel, agordu `CLOUDFLARE_TUNNEL_TOKEN` kaj rulu `docker compose --profile tunnel up -d`.

Por produkta uzo, vidu [`docker-compose.postgres.yml`](docker-compose.postgres.yml) (unu kluzo + PostgreSQL 18 + Kubo) aŭ [`docker-compose.multi-gateway.yml`](docker-compose.multi-gateway.yml) (du kluzoj malantaŭ Nginx kun komuna PostgreSQL kaj Kubo).

La kluzo pravalorizas malplenan datumbazon ĉe starto. Antaŭ ol startigi ĉi tiun version kun pli malnova datumbazo, sekvu la [eksterretan ĝisdatigan proceduron](docs/database-storage.md#upgrade-an-existing-database).

### Uzo kun AWS CLI

```bash
export AWS_ACCESS_KEY_ID=test
export AWS_SECRET_ACCESS_KEY=test
export AWS_DEFAULT_REGION=us-east-1

endpoint=http://127.0.0.1:9000
aws --endpoint-url "$endpoint" s3 mb s3://my-bucket
printf 'Hello, ipfS3!\n' | aws --endpoint-url "$endpoint" s3 cp - s3://my-bucket/hello.txt
aws --endpoint-url "$endpoint" s3 ls s3://my-bucket/
```

### Legado per IPFS

Akiru la CID per subskribita HEAD-peto, poste legu la saman dosieron tra la loka Kubo-kluzo:

```bash
cid=$(aws --endpoint-url "$endpoint" s3api head-object --bucket my-bucket --key hello.txt \
  --query ETag --output text | tr -d '"')
curl -fsS "http://127.0.0.1:8080/ipfs/$cid"
```

Rekta legado per IPFS preteriras la alirregulojn de S3. Ĉiu, kiu konas la CID de neĉifrita dosiero kaj povas akiri la blokojn, povas legi ĝin. Por ĉifrita objekto la CID identigas la ĉifritan enhavon.

## Agordado

Agordoj ŝargiĝas el `config.toml` (aŭ `IPFS_S3_CONFIG`) kaj superregeblas per medivariabloj. Vidu [`config.example.toml`](config.example.toml) por la plena skemo.

| Medivariablo | Celo | Defaŭlto |
| --- | --- | --- |
| `IPFS_S3_CONFIG` | Vojo al TOML-agorddosiero | `config.toml` |
| `IPFS_S3_BIND` | Aŭskulta adreso por S3 HTTP | `0.0.0.0:9000` |
| `IPFS_S3_KUBO_RPC_URL` | Adreso de la ĉefa Kubo RPC | `http://127.0.0.1:5001` |
| `IPFS_S3_COLD_KUBO_RPC_URL` | Aparta Kubo-nodo por `STANDARD_IA` | malŝaltita |
| `IPFS_S3_PRIMARY_PIN_MODE` | [Pinglado ĉe la ĉefa nodo](docs/async-primary-pins.md): `sync` aŭ `async` | `sync` |
| `IPFS_S3_DATABASE_URL` | Datumbaza adreso (SQLite aŭ PostgreSQL) | `sqlite::memory:` |
| `IPFS_S3_ACCESS_KEY_ID` | Statika S3-alirŝlosilo | `test` |
| `IPFS_S3_SECRET_ACCESS_KEY` | Statika S3-sekreta ŝlosilo | `test` |
| `IPFS_S3_MASTER_KEY` | 64-signa heksuma ĉefŝlosilo (por SSE-S3 kaj SSE-C-fingrospuroj) | nur nuloj (nur por evoluigo) |
| `IPFS_S3_METRICS_BIND` | Laŭvola adreso por Prometheus `/metrics` | malŝaltita |
| `IPFS_S3_TRUST_PROXY_HEADERS` | Fidi klient-IP-kapojn de inversa prokurilo por rapidlimigo | `false` |

Sano-kontrolaj finpunktoj sur la S3-pordo:
- `GET /health` — proceza viveco (`200 OK`)
- `GET /ready` — datumbaza preteco (`200 READY` / `503 NOT READY`)

`--ready-probe` kontrolas `/ready` ĉe la agordita S3-aŭskulta adreso. Se la kluzo aŭskultas ĉe ĉiuj interfacoj, la kontrolo uzas la lokan bukloadreson (defaŭlte `127.0.0.1:9000`). Ĝi ne uzas prokurilon nek sekvas alidirektojn, kaj sukcesas nur se ĝi ricevas `200` kun la preciza korpo `READY` ene de du sekundoj. `--config-explain` montras la efektivan sensekretan agordon.

## Ĉefaj Dezajnaj Kompromisoj

- **ETag = CID** — `ETag` estas la IPFS-CID anstataŭ MD5. Klientoj, kiuj strikte kontrolas MD5-ETag-ojn, eble bezonos malŝalti tiun kontrolon (vidu [klientan kongruecon](docs/client-compatibility.md)).
- **Metadatumoj en datumbazo, bajtoj en Kubo** — Forta S3-konsisteco venas el transakcioj en SQLite/PostgreSQL, dum Kubo konservas enhav-adresitajn blokojn.
- **Konservado ĉe la ĉefa nodo** — Forigo de objekto defaŭlte konservas la pinglon. Siteloj kun dediĉita deponejo povas uzi [grupan malpingladon kaj kunordigitan rubkolektadon](docs/repository-maintenance.md). Aliaj siteloj kaj versioj plu protektas komunajn CID-ojn.
- **Fiksa ĉefŝlosilo** — Konservu `IPFS_S3_MASTER_KEY` senŝanĝa dum la tuta vivdaŭro de ĉifritaj objektoj; rotacio de ĉefŝlosilo ne estas subtenata.
- **Fino de plurparta alŝuto** — En sinkrona reĝimo neĉifrita dosiero ricevas la saman radikan CID kiel ĉe tuta alŝuto. [Nesinkrona reĝimo](docs/async-primary-pins.md) povas ligi la CID-ojn de neĉifritaj partoj sen relegi ilin. Por ĉifrita objekto la kluzo aŭtentikigas kaj reĉifras la elektitajn partojn.

## Efikeco-Komparo

### Subskribitaj petoj kaj elŝuto de partoj

Ĉi-foje nur ipfS3 `0ecbb6f` estis mezurita en eldona reĝimo. Warp 1.3.1 rulis la testojn sinsekve per HTTP kun SigV4 en Docker-ponta reto sur unu gastiga sistemo, po 15 s kun 12 s analizitaj. La datumbazo PostgreSQL 18.7 kaj la deponejo Kubo 0.43.2 estis komence malplenaj. La ĉefa nodo uzis sinkronan pingladon. Warp raportis neniun eraron.

La [kompleta komparo](README.md#signed-object-io-and-part-reads) konservas la antaŭajn mezurojn. Kompare kun `bcdbc87`, la trafluo de STAT estis 7.7% pli alta, tiu de PUT de 64 KiB 23.5% pli malalta kaj tiu de la miksa testo 11.1% pli malalta. La mallongaj provoj okazis en apartaj seancoj kaj ne izolas la efikon de la kodŝanĝoj.

- `warp list --concurrent=1 --objects=1000 --max-keys=1000` listigis 1 000 ŝlosilojn per peto je 38,988.45 ŝlosiloj/s, kun P90 de 26.9 ms.
- `warp multipart --parts=4 --part.size=5MiB --concurrent=4` mezuris 87.50 [elŝutojn de partoj](docs/client-compatibility.md#reading-completed-parts) sekunde, po 5 MiB, kun P90 de 50.0 ms. La mezuro ne indikas alŝutan trafluon.

### ipfS3 `5122970`

Warp 1.3.1 mezuris ĉiun laborkvanton unufoje, sinsekve, per HTTP kun SigV4 en unu-gastiga Docker-ponta reto. La kluzo uzis PostgreSQL 18.7, Kubo 0.43.2 kaj la defaŭltan sinkronan pingladon (0 eraroj en ĉiuj finitaj testoj; RSS de la kluzo ĉirkaŭ 49.6 MiB). Warp analizis 57 s el la 60 s por PUT de 64 KiB kaj 27 s el ĉiu 30-sekunda testo. MinIO kaj RustFS ne estis remezuritaj.

| Laborkvanto | Samtempaj petoj | Operacioj/s | MiB/s | P50 de peto | Kompare al `34a1f3a` |
| --- | ---: | ---: | ---: | ---: | --- |
| PUT 64 KiB | 16 | 60.14 | 3.76 | 260.3 ms | **2.51×** op/s, **−65.9%** P50 (antaŭe 23.97 / 763.7 ms) |
| GET 64 KiB (256 objektoj) | 16 | 644.01 | 40.25 | 16.1 ms | Finiĝis pure (antaŭe blokita) |
| PUT 4 MiB | 8 | 49.36 | 197.43 | 156.2 ms | **1.24×** op/s, **−14.5%** P50 (antaŭe 39.81 / 182.6 ms) |
| GET 4 MiB (64 objektoj) | 8 | 87.94 | 351.77 | 82.4 ms | 0.87× op/s, +17.4% P50 (antaŭe 101.60 / 70.2 ms) |
| STAT (1 000 objektoj de 1 KiB) | 16 | 2,831.22 | — | 6.1 ms | **1.14×** op/s (antaŭe 2,480.58 / 5.2 ms) |
| Miksa 256 KiB (45% GET, 30% STAT, 15% PUT, 10% DELETE; 256 objektoj) | 16 | 222.23 | 33.33 | — | 0.65× op/s (antaŭe 341.29; aparta seanco) |

**Ĉefaj plibonigoj kompare al `34a1f3a`:**

- **Skriba varmvojo:** ordinaraj PUT-oj ne plu rezervas `import_destinations` nek `standard_mutation_leases`, ellasas po-skriban kalkuladon por senkvotaj siteloj, konservas varman lokigon rekte en `object_versions` kaj anstataŭigas varmajn DML-ekigilojn per eksplicitaj transakciaj GC-eventoj. Kun reala Kubo, PUT 64 KiB kreskis de 23.97 al **60.14 obj/s** (2.51×) kun P50 de 763.7 ms al **260.3 ms**, PUT 4 MiB atingis **197.43 MiB/s** (+24.0%), kaj STAT atingis **2,831.22 obj/s** (+14.1%).
- **Datumbaza ŝarĝo (para testo kun simulita Kubo):** en para 4 KiB PUT-testo (`8709a8c` → `d7b4437`, 8 samtempaj petoj, 512 petoj, testa profilo), SQL-ordonoj por PUT malpliiĝis je **69.8%** ĉe SQLite (`52.96 → 16.01`, `69.36 → 180.28 PUT/s`, 2.60×) kaj je **68.5%** ĉe PostgreSQL 18.7 (`53.98 → 17.01`, `24.77 → 211.62 PUT/s`, 8.54×). Kun reala sinkrona Kubo, eneligo de Kubo dominas grandajn objektojn kaj legadojn; GET 4 MiB kaj Miksa 256 KiB rezultis malpli alte ol la pli frua aparta seanco de `34a1f3a`.
- **Malgranda GET:** GET 64 KiB je 16 samtempaj petoj nun finiĝas pure je **644.01 obj/s** (40.25 MiB/s, P50 16.1 ms) sen halti ĉe respondkorpoj.

Du testoj de tiu pli frua versio ne donis validan trafluon:

- **LIST, 1 000 ŝlosiloj (`--noprefix --max-keys 1000`):** Warp raportis 39 298 erarojn (0.00 obj/s).
- **Plurparta objekto, 4 × 5 MiB:** Warp atendis parton de 5 MiB (`5 242 880` bajtoj) sed ricevis la tutan objekton de 20 MiB (`20 971 520` bajtoj) kun 499 eraroj; la testo ne mezuras alŝutan trafluon.

### Komparo inter konservejoj

La kolumno de ipfS3 montras la novajn rezultojn de `0ecbb6f`. La rezultoj de ununodaj MinIO (`RELEASE.2026-11-23`) kaj RustFS (`1.0.7`) devenas de pli fruaj mezuroj per Warp 1.3.1. La proporcioj dividas la trafluon de ipfS3 per la respektiva historia trafluo. Kun 8 samtempaj petoj, LIST dividas la 1 000 ŝlosilojn inter 8 prefiksoj, po 125 ŝlosiloj en ĉiu peto.

![Komparo de S3-efikeco: ipfS3 vs MinIO vs RustFS](docs/assets/benchmark-comparison.svg)

| Scenaro | ipfS3 (PG18 + Kubo) | MinIO | RustFS | ipfS3 kompare al MinIO / RustFS |
| --- | --- | --- | --- | --- |
| PUT 64 KiB (`C=16`) | 103.75 obj/s · 6.48 MiB/s (P50 149.8 ms) | 1,180.4 obj/s · 73.8 MiB/s (P50 12.6 ms) | 597.5 obj/s · 37.3 MiB/s (P50 25.6 ms) | 0.09× / 0.17× |
| GET 64 KiB (`C=16`) | 3,235.23 obj/s · 202.20 MiB/s (P50 4.9 ms) | 6,939.6 obj/s · 433.7 MiB/s (P50 2.0 ms) | 9,291.7 obj/s · 580.7 MiB/s (P50 1.6 ms) | 0.47× / 0.35× |
| PUT 4 MiB (`C=8`) | 85.23 obj/s · 340.93 MiB/s (P50 90.2 ms) | 94.7 obj/s · 378.7 MiB/s (P50 123.1 ms) | 59.4 obj/s · 237.7 MiB/s (P50 154.9 ms) | 0.90× / 1.43× |
| GET 4 MiB (`C=8`) | 189.65 obj/s · 758.59 MiB/s (P50 41.7 ms) | 701.3 obj/s · 2,805.4 MiB/s (P50 11.3 ms) | 208.7 obj/s · 834.8 MiB/s (P50 37.2 ms) | 0.27× / 0.91× |
| Elŝuto de parto (`4×5 MiB, C=8`) | 156.10 parts/s · 780.50 MiB/s (P50 51.1 ms) | 67.9 parts/s · 339.3 MiB/s (P50 66.2 ms) | 42.9 parts/s · 214.5 MiB/s (P50 113.1 ms) | 2.30× / 3.64× |
| Mixed 256 KiB (`45G/30S/15P/10D, C=16`) | 582.90 ops/s · 87.43 MiB/s | 2,183.2 ops/s · 327.5 MiB/s | 589.7 ops/s · 88.4 MiB/s | 0.27× / 0.99× |
| STAT 1K objektoj (`C=16`) | 5,074.92 obj/s (P50 3.0 ms) | 9,116.6 obj/s (P50 1.5 ms) | 9,969.5 obj/s (P50 1.4 ms) | 0.56× / 0.51× |
| LIST 1K objektoj (`C=8`) | 82,630.81 keys/s (P50 11.7 ms) | 32,655 keys/s (P50 29.8 ms) | 52,871 keys/s (P50 18.8 ms) | 2.53× / 1.56× |

Kun SSE-S3 kaj 8 samtempaj petoj de 4 MiB, PUT atingis 229.73 MiB/s kaj GET atingis 609.33 MiB/s. La RSS de la kluzo estis 79.9 MiB fine de la provoj kaj atingis maksimume 89.2 MiB.

## Dokumentaro

- [Agorda referenco](config.example.toml) — plena komentita TOML-ekzemplo (alidirektado, rapidlimigo, pinglado, vivciklo, ZIP, importoj)
- [Lokaj reguloj kaj sitelaj ACL-oj](docs/local-policies.md) — sitelaj ACL-oj, prefiksaj/anonimaj reguloj, etikedaj kondiĉoj
- [Provizoraj seancoj](docs/local-sessions.md) — eksterretaj STS-stilaj seanco-akreditaĵoj
- [Sitelaj spackvotoj](docs/bucket-quota.md) — bajtolimoj laŭ sitelo
- [Datumbaza konservado kaj ĝisdatigoj](docs/database-storage.md) — agordo kaj skema migrado por SQLite/PostgreSQL
- [Dosieruja CID](docs/directory-cid.md) — kreado de UnixFS-dosieruja CID por S3-prefikso
- [Dosieradministrado](docs/file-management.md) kaj [ZIP](docs/direct-zip.md) — serĉado, grupa kopiado kaj apartaj siteloj por arkivoj kaj elpakitaj dosieroj
- [Momentfotoj kaj migrado](docs/snapshots-and-migration.md) — komparo, restarigo, sinkronigo, CAR kaj laŭvola publikigo per IPNS
- [Objekta reakiro](docs/object-recovery.md) — kontrolo de kopioj, riparo kaj revenigo al varma konservado
- [Reakiro de fora pinglado](docs/pinning-recovery.md) — inspektado kaj reakiro de foraj pinglo-taskoj
- [Klienta kongrueco](docs/client-compatibility.md) — notoj por AWS CLI, SDK-oj kaj S3-klientoj
- [Statika Pastebin](pastebin/README.md) — retumila alŝut- kaj kundivid-interfaco kaj deplojo sur Cloudflare Pages
- [Vojmapo](ROADMAP.md) — planitaj funkcioj

## Evoluigado

Postulas Rust 1.92+ (eldono 2024).

```bash
cargo check
cargo test --lib --test integration
cargo run   # postulas lokan Kubo ĉe http://127.0.0.1:5001
```

Vidu [testan gvidilon](docs/testing.md) por testoj kun PostgreSQL, Docker kaj tutsistemaj provoj.

## Permesilo

Copyright (c) 2026 hugefiver. Licencita laŭ [AAAPL](LICENSE.md) (Anti American AI Public License).
