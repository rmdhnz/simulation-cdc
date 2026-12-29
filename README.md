# Banking Transaction Simulator

Simulator NestJS ini menghasilkan transaksi perbankan fiktif dan menerbitkan event JSON secara kontinu ke satu broker. Laju bawaan 1 event/detik. Dengan `SIMULATOR_ENABLED=true`, aplikasi mulai mengirim saat startup tanpa panggilan REST.

Proyek berakhir di broker. NeuronCDC dan PostgreSQL dikelola terpisah. **Format JSON di sini adalah kontrak simulasi.** Periksa dukungan source dan format yang diterima versi NeuronCDC yang terpasang, terutama untuk RabbitMQ. Untuk format lain seperti Debezium, sesuaikan `TransactionEventMapper.serialize()` dan, bila perlu, representasi key di adapter.

## Arsitektur

```mermaid
flowchart LR
  API[REST API] --> Scheduler[SimulatorService]
  Scheduler --> Store[TransactionStoreService]
  Store --> Gen[TransactionGeneratorService]
  Store --> Mapper[TransactionEventMapper]
  Scheduler --> Broker{MessageBroker}
  Broker -->|profil kafka| K[Kafka KRaft]
  Broker -->|profil rabbitmq| R[RabbitMQ]
  K -. ACK .-> Scheduler
  R -. Confirm atau return .-> Scheduler
  Scheduler --> Stats[Statistik]
  K -.-> N[NeuronCDC eksternal]
  R -.-> N
  N -.-> P[(PostgreSQL eksternal)]
```

Garis ke NeuronCDC menunjukkan rencana integrasi pengguna. Satu percobaan hanya menjalankan satu jalur.

## Persiapan

Gunakan Docker Desktop dengan integrasi Ubuntu WSL2 dan Docker Compose v2 atau lebih baru. Jalankan perintah dari direktori proyek di terminal Ubuntu. Untuk pengembangan lokal gunakan Node.js LTS 24.13.1 sesuai `.nvmrc` atau Node 22 mulai 22.13, serta npm. Instalasi melalui Docker saja tidak membutuhkan Node di host.

```bash
cp .env.example .env
docker compose --profile kafka config --quiet
docker compose --profile rabbitmq config --quiet
```

Sebelum pertama kali menjalankan RabbitMQ, ganti `RABBITMQ_PASSWORD` di `.env`. API dan UI hanya dipetakan ke loopback melalui Compose. Broker juga memakai loopback secara default. Gunakan jaringan lab terisolasi karena Kafka memakai PLAINTEXT, RabbitMQ memakai AMQP tanpa TLS, dan API tidak memiliki autentikasi. Saat menjalankan proses Node langsung di host, API mendengarkan di `0.0.0.0`.

## Eksperimen 1 — Kafka

```bash
docker compose --profile kafka up -d
docker compose --profile kafka ps
docker compose --profile kafka logs -f simulator-kafka
```

Compose membangun image simulator pada pemakaian pertama. Tekan Ctrl+C untuk keluar dari tampilan log. Setelah healthcheck Kafka berhasil, simulator membuat topic jika belum ada, lalu mengirim event dengan key `transaction_id`. Single-node KRaft memakai satu partisi secara default dan replication factor 1. Tersedia [Kafka UI](http://localhost:8080) mode baca. Buka **simulation → Topics → banking.transactions → Messages**, pilih offset awal, lalu cocokkan key dan `sequence`.

Untuk melihat lima pesan dari terminal, jalankan perintah berikut saat broker aktif. Ganti nama topic jika dikustomisasi.

```bash
docker compose --profile kafka exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic banking.transactions \
  --from-beginning --max-messages 5 --property print.key=true
```

Hentikan eksperimen sebelum pindah profil. Kedua simulator memetakan port API yang sama.

```bash
docker compose --profile kafka down
```

## Eksperimen 2 — RabbitMQ

```bash
docker compose --profile rabbitmq up -d
docker compose --profile rabbitmq ps
docker compose --profile rabbitmq logs -f simulator-rabbitmq
```

Buka [RabbitMQ Management](http://localhost:15672) dengan `RABBITMQ_USERNAME` dan `RABBITMQ_PASSWORD`. Periksa binding di **Exchanges → banking.exchange**, lalu jumlah pesan di **Queues and Streams → banking.transactions**. Untuk melihat isi, gunakan **Get messages** dengan opsi **requeue true** dan jumlah kecil sebelum NeuronCDC aktif. Operasi ini dapat mengubah urutan atau status redelivery. Hindari mengambil pesan dari antrean yang sedang dipakai untuk mengukur hasil konsumsi.

```bash
docker compose --profile rabbitmq down
```

Kedua perintah `down` mempertahankan named volume broker. Pesan lama dan offset dapat muncul lagi pada percobaan berikutnya. Untuk isolasi data, pilih topic baru atau kombinasi queue **dan** routing key baru sebelum mulai. Binding lama tetap ada di RabbitMQ. Hindari `down -v` jika data masih diperlukan.

## Menjalankan NestJS tanpa Docker

Siapkan broker sendiri atau jalankan hanya broker dan UI dari Compose. Pilih salah satu alternatif dalam blok berikut.

```bash
# Kafka
docker compose --profile kafka up -d kafka kafka-ui

# RabbitMQ
docker compose --profile rabbitmq up -d rabbitmq
```

Untuk broker eksternal, lewati langkah di atas dan sesuaikan `KAFKA_BROKERS` atau `RABBITMQ_HOST` serta `RABBITMQ_PORT`. Pastikan tidak ada simulator Compose yang memakai port API.

```bash
# Jika menggunakan nvm
nvm install
nvm use

npm ci
npm run typecheck
npm run lint
npm test -- --runInBand --detectOpenHandles

# Jalankan salah satu perintah berikut dari WSL
MESSAGE_BROKER=kafka npm run start:dev
MESSAGE_BROKER=rabbitmq npm run start:dev
```

Untuk menjalankan hasil kompilasi lokal gunakan `npm run build` lalu `npm run start:prod`. Hentikan proses dengan Ctrl+C. Perubahan kode pada mode watch dapat memulai ulang proses dan menghapus state.

## REST API

```bash
BASE=http://localhost:3000
curl -sS "$BASE/health"
curl -sS "$BASE/simulator/status"
curl -sS "$BASE/simulator/statistics"
curl -sS -X POST "$BASE/simulator/stop"
curl -sS -X POST "$BASE/simulator/start"
```

- `GET /health` mengembalikan HTTP 200 saat API dapat merespons. Status `degraded` menandai fase `retrying` atau `paused`. Field `connected` melaporkan kondisi terakhir yang diketahui adapter, tanpa melakukan ping tambahan.
- `GET /simulator/status` melaporkan broker, koneksi, laju konfigurasi, jumlah transaksi aktif, dan fase `running`, `retrying`, `paused`, `stopping` atau `stopped`.
- `POST /simulator/start` mengaktifkan satu scheduler. Panggilan berulang saat aktif mengembalikan status yang sama. Saat penghentian sedang berlangsung, API menolak start dengan HTTP 409. Tunggu sampai selesai.
- `POST /simulator/stop` membatalkan timer, menunggu operasi broker yang sedang berjalan, lalu memutus koneksi. API tetap aktif. Batch yang belum terkonfirmasi tetap di memori untuk start berikutnya.
- `GET /simulator/statistics` menambahkan counter berikut ke data status. Counter bertahan selama proses yang sama, termasuk setelah stop/start.

| Field | Arti |
|---|---|
| `uptime_seconds` | Umur service dalam detik, termasuk periode berhenti |
| `configured_events_per_second` | Target total semua operasi |
| `actual_events_per_second` | Laju event terkonfirmasi sekitar 10 detik terakhir dengan bucket 100 ms. Penyebut minimal 1 detik saat startup |
| `total_generated` | Jumlah event unik yang dibuat |
| `total_published` | Jumlah event dalam batch yang seluruhnya terkonfirmasi |
| `total_failed` | Jumlah percobaan batch yang gagal saat connect atau publish, termasuk retry |
| `total_pending` | `total_generated - total_published`, termasuk batch yang sedang di-retry atau ditahan |
| `total_insert`, `total_update`, `total_delete` | Jumlah tiap operasi terkonfirmasi. Total ketiganya sama dengan `total_published` |
| `active_transactions` | Transaksi di memori yang menunggu UPDATE atau DELETE |

## Workload dan siklus transaksi

1. Scheduler meminta batch dari store. DELETE yang siap dan UPDATE yang sudah jatuh tempo didahulukan. Slot tersisa dipakai untuk INSERT selama kapasitas cukup.
2. Generator memakai `node:crypto` untuk UUID dan data acak. Jenis transaksi meliputi TRANSFER, DEPOSIT, WITHDRAWAL dan PAYMENT. Hanya TRANSFER mengisi rekening tujuan. Nominal IDR merupakan bilangan bulat Rp1.000 hingga Rp10.000.000. Timestamp UTC berasal dari `toISOString()`.
3. INSERT menghasilkan status PENDING. Sesudah ACK, store menjadwalkan UPDATE paling cepat `UPDATE_DELAY_MS` kemudian. Probabilitas status akhir adalah 85% SUCCESS, 10% FAILED dan 5% CANCELLED.
4. Sesudah UPDATE terkonfirmasi, peluang `DELETE_PROBABILITY` menentukan apakah transaksi akan dijadwalkan untuk DELETE di batch berikutnya. Transaksi lain dilepas dari memori tanpa mengirim DELETE. DELETE terkonfirmasi menghapus data dari store.
5. `event_id` unik per perubahan. Urutan per `transaction_id` adalah 1 → 2 → 3 jika dihapus. Store tidak menjadwalkan dua perubahan untuk ID yang sama dalam satu batch.

Untuk melihat lifecycle lengkap dengan mudah, atur `MAX_ACTIVE_TRANSACTIONS=1`, `DELETE_PROBABILITY=1`, `EVENTS_PER_SECOND=1`, dan `LOG_EACH_MESSAGE=true`. Akan ada jeda saat menunggu UPDATE. Kembalikan kapasitas sebelum uji beban.

Untuk mengubah laju, edit `EVENTS_PER_SECOND` di `.env` lalu terapkan ulang profil yang aktif. Contoh perubahan sementara dari shell untuk Kafka berikut akan membuat ulang simulator dan mereset state lokal.

```bash
EVENTS_PER_SECOND=100 docker compose --profile kafka up -d simulator-kafka
```

Gunakan `docker compose --profile rabbitmq up -d simulator-rabbitmq` untuk perubahan konfigurasi RabbitMQ. Setelah mengubah source, tambahkan `--build` pada perintah `up`. Restart biasa tidak memuat ulang environment Compose.

| Target event/detik | Event maksimum per batch | Interval nominal |
|---:|---:|---:|
| 1 | 1 | 1.000 ms |
| 10 | 1 | 100 ms |
| 100 | 2 | 20 ms |
| 500 | 10 | 20 ms |
| 1.000 | 20 | 20 ms |

Ukuran batch dihitung sebagai `ceil(rate / 50)` dan interval sebagai `1000 × batchSize / rate` ms. Satu loop asynchronous menunggu hasil publish sebelum melanjutkan. Tidak ada antrean slot yang terlewat. Jika broker lambat atau kapasitas habis, laju aktual dapat turun. Pada 1.000 event/detik dengan delay 5 detik, sediakan setidaknya 5.000 slot untuk gelombang INSERT awal. Semua operasi berbagi anggaran laju. Retry menggunakan batch yang sama dan dapat menambah lalu lintas di jaringan.

## Konfirmasi, retry dan penghentian

- [KafkaJS](https://kafka.js.org/docs/producing) mengirim seluruh batch melalui satu `send` dengan `acks=-1` dan `maxInFlightRequests=1`. KafkaJS menggunakan key untuk pemilihan partisi. Jangan mengubah jumlah partisi di tengah pengujian urutan. Dengan satu replika tidak ada redundansi jika node hilang.
- [RabbitMQ publisher confirms](https://www.rabbitmq.com/docs/confirms) memakai confirm channel, pesan persisten, exchange direct durable dan queue durable. `mandatory=true` membuat pesan tanpa tujuan dikembalikan. Adapter memperlakukan return atau NACK sebagai kegagalan dan menunggu `drain` saat buffer penuh.
- Store dan counter sukses hanya berubah setelah seluruh batch berhasil. Timeout request Kafka dan tunggu confirm RabbitMQ ditetapkan 10 detik. Timeout tersebut berlaku per operasi. Waktu koneksi, deklarasi topologi dan penutupan dapat menambah waktu tunggu.
- Jika connect atau publish gagal, simulator memutus koneksi dan mencoba kembali dengan event yang sama. Default satu percobaan awal dan lima retry dengan jeda 0,5, 1, 2, 4 dan 8 detik. Batas jeda 10 detik. Setelah habis, fase menjadi `paused`. Perbaiki broker kemudian gunakan `POST /simulator/start` dalam proses yang sama untuk mengirim ulang batch tertahan.
- Jika sebagian pesan diterima sebelum timeout, retry seluruh batch dapat membuat duplikat. Gunakan `event_id` untuk evaluasi duplikat dan `transaction_id` bersama `sequence` untuk memeriksa urutan. Tidak ada jaminan exactly-once. ACK broker tidak menjamin NeuronCDC sudah membaca atau PostgreSQL sudah melakukan commit.
- SIGINT dan SIGTERM memicu shutdown NestJS. Simulator membatalkan timer, menunggu operasi aktif, menutup koneksi, dan mencatat ID yang belum dikonfirmasi. **State, statistik, dan batch tertahan hilang ketika proses keluar.** Transaksi pending dari proses sebelumnya bisa tidak pernah menerima UPDATE. Broker menyimpan datanya sendiri di named volume. Batasi durasi pengujian tanpa consumer dan pantau pemakaian disk, terutama pada antrean RabbitMQ.

## Contoh payload

Ketiga contoh memakai transaksi yang sama. Setiap retry mempertahankan seluruh event, termasuk waktu dan ID.

### INSERT

```json
{
  "event_id": "b36e5682-e8ab-42bf-9e36-001cad793300",
  "operation": "INSERT",
  "table": "transactions",
  "sequence": 1,
  "event_time": "2026-12-28T02:00:00.000Z",
  "before": null,
  "after": {
    "transaction_id": "550e8400-e29b-41d4-a716-446655440001",
    "account_number": "1000000001",
    "destination_account_number": "2000000002",
    "transaction_type": "TRANSFER",
    "amount": 150000,
    "currency": "IDR",
    "status": "PENDING",
    "description": "Fund transfer",
    "created_at": "2026-12-28T02:00:00.000Z",
    "updated_at": "2026-12-28T02:00:00.000Z"
  }
}
```

### UPDATE

```json
{
  "event_id": "b36e5682-e8ab-42bf-9e36-001cad793301",
  "operation": "UPDATE",
  "table": "transactions",
  "sequence": 2,
  "event_time": "2026-12-28T02:00:05.000Z",
  "before": {
    "transaction_id": "550e8400-e29b-41d4-a716-446655440001",
    "account_number": "1000000001",
    "destination_account_number": "2000000002",
    "transaction_type": "TRANSFER",
    "amount": 150000,
    "currency": "IDR",
    "status": "PENDING",
    "description": "Fund transfer",
    "created_at": "2026-12-28T02:00:00.000Z",
    "updated_at": "2026-12-28T02:00:00.000Z"
  },
  "after": {
    "transaction_id": "550e8400-e29b-41d4-a716-446655440001",
    "account_number": "1000000001",
    "destination_account_number": "2000000002",
    "transaction_type": "TRANSFER",
    "amount": 150000,
    "currency": "IDR",
    "status": "SUCCESS",
    "description": "Fund transfer",
    "created_at": "2026-12-28T02:00:00.000Z",
    "updated_at": "2026-12-28T02:00:05.000Z"
  }
}
```

### DELETE

```json
{
  "event_id": "b36e5682-e8ab-42bf-9e36-001cad793302",
  "operation": "DELETE",
  "table": "transactions",
  "sequence": 3,
  "event_time": "2026-12-28T02:00:06.000Z",
  "before": {
    "transaction_id": "550e8400-e29b-41d4-a716-446655440001",
    "account_number": "1000000001",
    "destination_account_number": "2000000002",
    "transaction_type": "TRANSFER",
    "amount": 150000,
    "currency": "IDR",
    "status": "SUCCESS",
    "description": "Fund transfer",
    "created_at": "2026-12-28T02:00:00.000Z",
    "updated_at": "2026-12-28T02:00:05.000Z"
  },
  "after": null
}
```

## Konfigurasi environment

`.env.example` berisi nilai awal untuk proses di host. Environment shell lebih diutamakan daripada `.env`. Dalam Compose, profil memilih adapter dan mengganti alamat koneksi internal agar profil RabbitMQ tetap berfungsi walaupun `MESSAGE_BROKER=kafka` di file host. Hindari mengaktifkan kedua profil sekaligus.

| Parameter | Default | Fungsi |
|---|---|---|
| `APP_PORT` | 3000 | Port API 1–65535 |
| `NODE_ENV` | development | development, test, production. Compose tanpa .env memakai production |
| `MESSAGE_BROKER` | kafka | Pilihan lokal kafka atau rabbitmq |
| `SIMULATOR_ENABLED` | true | Start otomatis saat bootstrap. Nilai false tetap menyediakan REST |
| `EVENTS_PER_SECOND` | 1 | Target total per detik, integer 1–1000 |
| `MAX_ACTIVE_TRANSACTIONS` | 10000 | Batas transaksi di store, 1–1000000 |
| `UPDATE_DELAY_MS` | 5000 | Jeda minimum dari konfirmasi INSERT dalam ms, 0–86400000 |
| `DELETE_PROBABILITY` | 0.05 | Peluang DELETE setelah UPDATE, 0–1 |
| `MAX_RETRIES` | 5 | Banyak percobaan tambahan, 0–10 |
| `RETRY_BASE_MS` | 500 | Jeda pertama dalam ms, 100–10000 |
| `LOG_EACH_MESSAGE` | false | Log operation, event ID, key dan sequence per event sukses. Nonaktifkan saat uji beban |
| `STATS_INTERVAL_MS` | 30000 | Interval log statistik dalam ms, 1000–3600000 |
| `KAFKA_BROKERS` | localhost:29092 | Bootstrap untuk Node di host, daftar host:port dipisah koma. Compose memakai kafka:9092 |
| `KAFKA_CLIENT_ID` | cdc-simulator | Identitas client Kafka |
| `KAFKA_TOPIC` | banking.transactions | Nama topic target |
| `KAFKA_EVENT_FORMAT` | simulation | Pilih `debezium` untuk mengirim envelope CDC dengan `op`, `before`, dan `after` |
| `KAFKA_PARTITIONS` | 1 | Jumlah partisi topic baru, 1–100 |
| `KAFKA_ADVERTISED_HOST` | localhost | Nama host atau IPv4 listener eksternal tanpa skema dan port |
| `KAFKA_EXTERNAL_PORT` | 29092 | Port host sekaligus port eksternal yang diumumkan Kafka |
| `KAFKA_UI_PORT` | 8080 | Port Kafka UI di host |
| `RABBITMQ_HOST` | localhost | Server AMQP untuk Node lokal. Compose memakai rabbitmq |
| `RABBITMQ_PORT` | 5672 | Port AMQP host. Port internal Compose tetap 5672 |
| `RABBITMQ_USERNAME` | simulator | Akun AMQP dan Management UI |
| `RABBITMQ_PASSWORD` | change_me | Kata sandi contoh. Ganti sebelum inisialisasi volume |
| `RABBITMQ_EXCHANGE` | banking.exchange | Nama direct exchange |
| `RABBITMQ_QUEUE` | banking.transactions | Nama queue durable |
| `RABBITMQ_ROUTING_KEY` | banking.transactions | Routing key publish dan binding |
| `RABBITMQ_UI_PORT` | 15672 | Port Management UI di host |
| `BROKER_BIND_IP` | 127.0.0.1 | IP host untuk publikasi port broker. Tidak mengubah binding API atau UI |

## Koneksi untuk NeuronCDC

### Lab PostgreSQL `lab_dst`

Gunakan agent Kafka terpisah untuk jalur **Simulator → Kafka → NeuronCDC → `lab_dst.public.transactions`**. Database `lab_src` tetap menjadi sumber untuk percobaan PostgreSQL yang sudah ada. Pada contoh konfigurasi Kafka bawaan NeuronCDC, mode `JSON` memetakan setiap record ke INSERT. Mode `DEBEZIUM` membaca operasi `c`, `u`, dan `d` dari payload.

1. Muat profil lab dan buat tabel target. SQL dan konfigurasi berikut mengasumsikan role `cdc_agent`, port PostgreSQL `55432`, serta agent di host yang sama dengan Docker. Sesuaikan path absolut di YAML bila lokasi proyek berbeda.

   ```bash
   source ~/neuron/.neuron_profile
   lab_sql -d lab_dst -f examples/neuroncdc/lab-dst.sql
   lab_sql -d lab_repo -c 'CREATE SCHEMA IF NOT EXISTS neuroncdc_kafka AUTHORIZATION cdc_agent;'
   install -m 600 examples/neuroncdc/kafka-to-lab-dst.example.yaml "$LAB_HOME/agent-kafka.yaml"
   ```

   Langkah penyalinan konfigurasi ditujukan untuk setup pertama. Untuk percobaan selanjutnya gunakan file yang sudah diisi. Isi password target dan repository secara lokal. Agent Kafka punya nama, work directory, consumer group, dan skema repository sendiri.
2. Atur `KAFKA_TOPIC=banking.transactions.cdc`, `KAFKA_EVENT_FORMAT=debezium`, `EVENTS_PER_SECOND=1` dan `DELETE_PROBABILITY=0` di `.env`. Topic baru memisahkan payload Debezium dari pesan lama yang memakai `operation`. Naikkan `UPDATE_DELAY_MS` ke 15000 jika ingin mengamati status PENDING lebih lama. Jalankan ulang producer agar membuat topic.

   ```bash
   docker compose --profile kafka up -d --build --no-deps simulator-kafka
   ```

3. Pakai JAR dari rilis yang mendukung Kafka, contoh di bawah menggunakan paket 1.4.3 yang tersedia di lab. Migrasikan repository Kafka dan jalankan agent baru.

   ```bash
   export NEURONCDC_AGENT_JAR="$NEURON_HOME/neuroncdc-agent-1.4.3.jar"
   bash "$NEURON_HOME/scripts/repository/migrate.sh" --db postgres --config "$LAB_HOME/agent-kafka.yaml"
   bash "$NEURON_HOME/scripts/run-agent.sh" "$LAB_HOME/agent-kafka.yaml"
   ```

   Template memakai `startFrom: EARLIEST` untuk percobaan pertama pada topic dan group baru. Gunakan `CHECKPOINT` untuk melanjutkan group yang sudah memiliki offset.
4. Lihat hasil di target dari terminal lain yang sudah memuat profil lab.

   ```bash
   lab_sql -d lab_dst -c 'SELECT transaction_id, status, amount, updated_at FROM public.transactions ORDER BY updated_at DESC LIMIT 10;'
   ```

   Cocokkan satu ID dengan event `c` dan `u` di Kafka UI. Setelah keduanya terlihat, atur `DELETE_PROBABILITY=1`, terapkan ulang simulator, lalu pantau transaksi **baru** dari event `c` hingga `d`. Sesudah `d` diterapkan, query berdasarkan ID tersebut harus mengembalikan nol baris.

### Alamat broker dan parameter koneksi

Gunakan hanya jika konektor dan pemetaan event telah diverifikasi di instalasi Anda. Informasi ini mendeskripsikan broker yang disediakan proyek.

| Opsi | Kafka | RabbitMQ |
|---|---|---|
| Dari host Docker | `localhost:29092` | `localhost:5672` |
| Dari service pada network Compose `lab` yang sama | `kafka:9092` | `rabbitmq:5672` |
| Protokol | PLAINTEXT | AMQP 0-9-1, vhost `/` |
| Akses | Tanpa SASL | Username dan password dari `.env` |
| Sumber | Topic `banking.transactions` | Queue `banking.transactions` |
| Identitas | Key `transaction_id` | Property `messageId` berisi `event_id` |
| Payload | JSON UTF-8 | JSON UTF-8 |
| Pengaturan awal yang disarankan jika tersedia | Consumer group khusus dan earliest untuk group baru | Satu consumer untuk observasi urutan, ACK setelah apply |

Jika NeuronCDC berada di mesin lain, `localhost` mengarah ke mesin itu sendiri. Atur `BROKER_BIND_IP` ke IP antarmuka lab yang dapat dijangkau dari mesin tersebut. Pada Docker Desktop, bila binding IP tertentu tidak tersedia, gunakan `0.0.0.0` hanya di lab terisolasi dan batasi akses firewall ke mesin yang diperlukan. Untuk Kafka, set juga `KAFKA_ADVERTISED_HOST` ke DNS/IP host Docker yang dapat diakses client. Gunakan alamat dan port tersebut pada bootstrap NeuronCDC dan `KAFKA_BROKERS` bila menjalankan Node secara lokal. Terapkan ulang konfigurasi Compose. Port 9093 untuk controller KRaft tidak diekspos.

## Struktur dan tanggung jawab

```text
.
├── src/
│   ├── main.ts
│   ├── app.module.ts
│   ├── config/
│   │   ├── settings.module.ts
│   │   ├── settings.ts
│   │   └── settings.spec.ts
│   ├── broker/
│   │   ├── broker.module.ts
│   │   ├── broker.spec.ts
│   │   ├── message-broker.ts
│   │   ├── kafka/kafka-producer.service.ts
│   │   └── rabbitmq/rabbitmq-producer.service.ts
│   ├── transaction/
│   │   ├── transaction.module.ts
│   │   ├── transaction.ts
│   │   ├── transaction-generator.service.ts
│   │   ├── transaction-store.service.ts
│   │   ├── transaction-event.mapper.ts
│   │   └── transaction.spec.ts
│   ├── simulator/
│   │   ├── simulator.module.ts
│   │   ├── simulator.controller.ts
│   │   ├── simulator.service.ts
│   │   ├── simulator-statistics.service.ts
│   │   └── simulator.service.spec.ts
│   └── health/health.controller.ts
├── .dockerignore
├── .env.example
├── .gitignore
├── .nvmrc
├── .prettierrc
├── compose.yaml
├── Dockerfile
├── eslint.config.mjs
├── nest-cli.json
├── package.json
├── package-lock.json
├── README.md
├── tsconfig.build.json
└── tsconfig.json
```

- `main.ts` mengaktifkan shutdown hooks dan HTTP. `AppModule` menggabungkan modul dan `HealthController`.
- `SettingsModule` membaca dan memvalidasi environment sekali melalui `@nestjs/config`, lalu menyediakan object konfigurasi bertipe kuat.
- `TransactionModule` menyediakan generator data, mapper untuk envelope serta serialisasi JSON, dan store berupa dua Map berurutan untuk UPDATE dan DELETE.
- `BrokerModule` menyediakan token `MESSAGE_BROKER` melalui factory. Hanya satu instance `KafkaProducerService` atau `RabbitMQProducerService` yang dibuat. Adapter menangani koneksi, pembuatan tujuan, publish dan penutupan.
- `SimulatorModule` menghubungkan controller dengan `SimulatorService` untuk lifecycle, scheduling dan retry. `SimulatorStatisticsService` memisahkan penghitungan counter serta laju aktual.

## Dependensi

Versi tepat dikunci di `package-lock.json`. Gunakan npm agar hasil instalasi konsisten.

| Paket | Alasan |
|---|---|
| `@nestjs/common`, `@nestjs/core`, `@nestjs/platform-express` | NestJS 11, dependency injection, lifecycle, logging dan REST |
| `@nestjs/config` 4.0.4 | Membaca .env dan memanggil validasi saat startup |
| `kafkajs` 2.2.4 | Client JavaScript dengan admin topic, keyed batch, ACK dan timeout tanpa kompilasi native |
| `amqplib` 0.10.9 | Kendali langsung atas confirm channel, mandatory return dan backpressure AMQP |
| `reflect-metadata`, `rxjs` | Metadata decorator dan dukungan reactive API NestJS |
| `typescript`, `@nestjs/cli`, `@nestjs/schematics`, `ts-node`, `tsconfig-paths`, `source-map-support` | Tooling TypeScript strict, pengembangan, kompilasi dan debugging |
| `jest`, `ts-jest`, `@types/jest` | Unit test TypeScript dengan mock broker dan waktu virtual |
| `@types/node`, `@types/amqplib`, `@types/express` | Deklarasi tipe untuk runtime dan pustaka |
| `eslint`, `@eslint/js`, `@eslint/eslintrc`, `typescript-eslint`, `globals`, `prettier`, `eslint-config-prettier`, `eslint-plugin-prettier` | Analisis statis dan format source |

Dockerfile memakai tahap kompilasi, instalasi dependensi produksi, dan runtime non-root. Compose memakai Apache Kafka 3.9.1, Kafbat Kafka UI v1.2.0, RabbitMQ 4.2.4 Management dan named volume terpisah.

## Troubleshooting dan verifikasi manual

| Gejala | Pemeriksaan |
|---|---|
| Modul hilang atau ada sisa node_modules dari pnpm | Jalankan `npm ci` dari root dengan akses registry npm, kemudian ulangi typecheck, lint dan Jest |
| Container belum siap | Periksa `docker compose --profile kafka ps` atau `docker compose --profile rabbitmq ps` dan log broker. Simulator menunggu healthcheck |
| Simulator berhenti mengirim | Periksa `/simulator/status` dan log. Untuk `paused` perbaiki penyebab lalu POST start. Untuk `stopped` periksa flag startup |
| Kafka bootstrap berhasil tetapi metadata gagal | Periksa advertised host dan port dari jaringan consumer. Gunakan listener internal hanya dalam jaringan Compose |
| Topic tidak terlihat | Topic dibuat ketika simulator mulai mengirim. Periksa izin create, healthcheck dan nama topic |
| Login RabbitMQ gagal setelah mengubah .env | Akun default dibuat saat volume pertama diinisialisasi. Gunakan kredensial volume tersebut atau perbarui melalui administrator broker |
| RabbitMQ mengembalikan pesan atau PRECONDITION_FAILED | Periksa routing key, binding, tipe exchange dan durability. Coba nama topologi baru untuk menghindari konflik |
| Laju aktual rendah | Periksa waktu ACK, kapasitas store, delay, disk broker, resource Docker Desktop dan log per message |
| Port sibuk | Hentikan profil sebelumnya atau ubah port host. Sesuaikan alamat client Kafka jika port eksternal berubah |

Untuk smoke test, amati tiga operasi pada satu ID dengan konfigurasi lifecycle di atas. Pastikan isi `before` identik dengan `after` sebelumnya. Setelah stop, periksa `total_pending` dan konsistensi jumlah operasi. Uji gangguan hanya pada broker lab dan periksa apakah retry mempertahankan ID. Ulangi dengan laju 10, 100, 500, dan 1.000 sambil mengamati waktu ACK dan backlog broker. Unit test memakai mock, sehingga konektivitas, persistensi dan throughput nyata perlu diverifikasi pada lingkungan Anda.

