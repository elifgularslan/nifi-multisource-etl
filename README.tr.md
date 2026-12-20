# SWE 307 Büyük Veri Projesi 5 — Apache NiFi, Hadoop HDFS ve HiveQL ile Çok Kaynaklı ETL

<p align="center">
  <a href="README.md"><strong>🇬🇧 English</strong></a> ·
  <a href="README.tr.md"><strong>🇹🇷 Türkçe</strong></a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Apache%20NiFi-ETL%20Orkestrasyonu-f59e0b?style=for-the-badge" alt="Apache NiFi" />
  <img src="https://img.shields.io/badge/MongoDB%20%2B%20MySQL-%C3%87ok%20Kaynakl%C4%B1-06b6d4?style=for-the-badge" alt="Çok Kaynaklı" />
  <img src="https://img.shields.io/badge/Hadoop%20HDFS%20%2B%20HiveQL-Analitik-8b5cf6?style=for-the-badge" alt="Hadoop ve HiveQL" />
  <img src="https://img.shields.io/badge/Python-3.9%2B-10b981?style=for-the-badge" alt="Python 3.9+" />
</p>

**SWE 307 Büyük Veri Projesi 5** kapsamında geliştirilmiş uçtan uca bir Extract-Transform-Load (ETL) ve Büyük Veri Analitik platformudur. İki farklı bulut veritabanı sunucusundan (**EC2-1 MongoDB** — port `27017` ve **EC2-2 MySQL** — port `3306`) farklı formatlardaki verileri çeker, özel **Dönüştürücüler (Converter)** üzerinden temizleyip standartlaştırır, **Apache NiFi** ile **Hadoop HDFS**'e yükler ve **HiveQL ile Analitik Çalışmalar** yürütür. Tüm akış modern bir web kontrol panelinden canlı olarak izlenebilir ve yönetilebilir.

> Şekil 1'deki her adımı terminal ve arayüz üzerinden kanıtlamak için adım adım sunum/test rehberi: **[TEST_AND_DEMO_GUIDE.md](TEST_AND_DEMO_GUIDE.md)**.

---

## Sistem Mimarisi (Şekil 1)

```mermaid
flowchart LR
    subgraph EC2_1["EC2-1 · Port 27017"]
        MONGO[("MongoDB\nDB: Expenses\n(BSON / JSON)")]
    end

    subgraph EC2_2["EC2-2 · Port 3306"]
        MYSQL[("MySQL\nDB: Employee\n(emp, dept)")]
    end

    CONV1["Converter 1\nMongoDB → NDJSON/CSV"]
    CONV2["Converter 2\nMySQL → NDJSON/CSV"]

    subgraph HADOOP_NODE["Ana Büyük Veri Sunucusu (Linux VM)"]
        NIFI(("Apache NiFi\nJolt · Doğrulama · PutHDFS"))
        subgraph HADOOP["Hadoop Ekosistemi"]
            HDFS[("HDFS\n/user/swe307/")]
            HIVE(("Apache Hive\nswe307_analytics"))
            HIVE --> HDFS
        end
        NIFI --> HDFS
    end

    ANALYZE["HiveQL ile\nAnalitik Çalışma"]

    MONGO -->|27017| CONV1 --> NIFI
    MYSQL -->|3306| CONV2 --> NIFI
    HIVE --> ANALYZE
```

---

## Arayüz Ekran Görüntüleri

### 1. Mimari Topoloji ve Canlı Telemetri
Şekil 1 mimarisinin canlı animasyonlu görünümü, KPI özet kartları, Departman Maaş vs. Harcama (çapraz kaynak join) grafiği ve Aylık Harcama Trendi.
![Mimari ve Genel Bakış](docs/screenshots/01_overview_topology.png)

### 2. ETL Dönüştürücüler (Converters) ve Apache NiFi Akışı
Her iki Converter servisinin dönüşüm logları, Apache NiFi işlemci tanımları (`GetMongo`, `ExecuteSQL`, `ConvertAvroToJSON`, `JoltTransformJSON`, `ConvertRecord`, `PutHDFS`) ve çalışma geçmişi.
![Dönüştürücüler ve NiFi Akışı](docs/screenshots/02_etl_converters_nifi.png)

### 3. Hadoop HDFS Gezgini
`/user/swe307/raw/*` ve `/user/swe307/curated/*` dizinlerindeki dosyaları boyut, replikasyon ve canlı NDJSON/CSV içerik önizlemesi ile inceleme ekranı.
![Hadoop HDFS Gezgini](docs/screenshots/03_hdfs_explorer.png)

### 4. HiveQL Analitik Çalışma Alanı (Workbench)
MySQL Çalışan/Departman ve MongoDB Harcama verilerini birleştiren 6 hazır analitik sorgu ve etkileşimli HiveQL editörü.
![HiveQL Analitik Çalışma Alanı](docs/screenshots/04_hiveql_analytics.png)

### 5. Kaynak Veri Gezgini (Çalışanlar + Görseller ve Harcamalar)
`emp.csv` + `dept.csv` dosyalarından temizlenmiş çalışan profilleri (`smith.jpg`–`miller.jpg` görselleriyle) ve normalize edilmiş MongoDB harcama tablosu.
![Çalışanlar ve Harcamalar Gezgini](docs/screenshots/05_employees_expenses.png)

---

## Temel Özellikler ve Veri Dönüşümleri

- **Doğrudan Sistem Kurulumu**: MongoDB, MySQL, Hadoop HDFS, Apache Hive, Apache NiFi, Python Converter servisleri ve Web Arayüzü doğrudan Ubuntu / AWS EC2 / Azure VM veya yerel bilgisayarda çalışacak şekilde yapılandırılmıştır.
- **Çift Çalışma Modu**:
  - `simulation` (varsayılan): Harici web paketi kurulumu gerektirmeden herhangi bir Windows/macOS/Linux bilgisayarda anında çalışır (Python standart kütüphanesi + yerel HDFS yansıması + SQLite destekli HiveQL motoru).
  - `live`: Doğrudan gerçek AWS EC2 / Azure VM sunucularına (`EC2-1:27017`, `EC2-2:3306`, NiFi `ListenHTTP`, WebHDFS, HiveServer2) bağlanır.
- **Converter 1 (`converters/mongo_converter.py`)**:
  - EC2-1 (`:27017`) üzerindeki `Expenses.expenses` koleksiyonundan BSON/JSON belgelerini çeker.
  - MongoDB `_id` alanını temizler, para birimi/durum alanlarını standartlaştırır, Hive CSV SerDe uyumluluğu için açıklamalardaki virgülleri temizler ve `year_month` (`YYYY-AA`) bölümleme (partition) sütununu türetir.
- **Converter 2 (`converters/mysql_converter.py`)**:
  - EC2-2 (`:3306`) üzerindeki `Employee` veritabanından `emp` ve `dept` tablolarını çeker.
  - `emp.csv` içindeki veri anomalilerini düzeltir: `KING` kaydındaki `\000` yönetici değerini `NULL` yapar, boş `comm` alanlarını `0.00` olarak normalize eder, `17-DEC-1980` formatındaki tarihleri ISO-8601 (`1980-12-17`) biçimine çevirir ve `total_comp = sal + comm` alanını hesaplar.

---

## Proje Dizin Yapısı

```text
swe307-nifi-etl/
├── README.md                          # İngilizce dokümantasyon
├── README.tr.md                       # Türkçe dokümantasyon
├── .env.example                       # Native EC2 / NiFi / HDFS / Hive yapılandırma örneği
├── requirements.txt                   # İsteğe bağlı canlı DB sürücüleri (pymongo, mysql-connector)
├── data/
│   ├── emp.csv                        # Proje PDF'indeki birebir çalışan verisi
│   ├── dept.csv                       # Proje PDF'indeki birebir departman verisi
│   ├── expenses.csv                   # Harcamalar verisi (empno/deptno ilişkili 28 kayıt)
│   ├── expenses.json                  # EC2-1 mongoimport için JSON dizisi
│   └── images/                        # Çalışan profil görselleri (smith.jpg .. miller.jpg)
├── converters/
│   ├── config.py                      # Ortam ve bağlantı ayarları yükleyici
│   ├── mongo_converter.py             # Converter 1: EC2-1 MongoDB -> NDJSON/CSV -> NiFi
│   ├── mysql_converter.py             # Converter 2: EC2-2 MySQL -> NDJSON/CSV -> NiFi
│   └── etl_engine.py                  # Birleşik ETL orkestratörü ve HiveQL motoru
├── nifi/
│   ├── swe307_etl_flow.json           # Apache NiFi'ye içe aktarılabilir akış tanımı
│   └── jolt_specs/
│       ├── expenses_jolt.json         # MongoDB Expenses için JoltTransformJSON şeması
│       └── employee_jolt.json         # MySQL Employee için JoltTransformJSON şeması
├── hive/
│   ├── 01_create_tables.hql           # Hive External Tabloları ve Çapraz Kaynak View DDL
│   ├── 02_analytical_queries.hql      # Analitik HiveQL Sorguları
│   └── run_hive_analytics.sh          # Native Hive CLI çalıştırıcı
├── scripts/                           # Ubuntu / AWS EC2 / Azure kurulum betikleri
│   ├── setup_ec2_1_mongodb.sh         # EC2-1 üzerinde MongoDB 7.0 kurulumu (:27017)
│   ├── setup_ec2_2_mysql.sh           # EC2-2 üzerinde MySQL 8.0 kurulumu (:3306)
│   ├── setup_hadoop_hive_nifi.sh      # OpenJDK 11, Hadoop, Hive ve NiFi kurulumu
│   ├── seed_databases.py              # MongoDB ve MySQL veri yükleme betiği
│   ├── generate_avatars.py            # Çalışan görsellerini ve expenses.json dosyasını üretir
│   └── capture_screenshots.py         # Arayüz ekran görüntülerini otomatik alır
├── web/
│   ├── app.py                         # Harici bağımlılıksız native Python HTTP ve REST API sunucusu
│   └── static/                        # Modern koyu tema cam efektli web arayüzü (HTML/CSS/JS)
└── docs/screenshots/                  # Arayüzden alınan ekran görüntüleri
```

---

## Hızlı Başlangıç (Yerel Çalıştırma)

Harici web paketi kurulumu gerekmez — doğrudan **Python 3.9+** ile çalışır:

```bash
# 1. Proje klasörüne girin
cd swe307-nifi-etl

# 2. Native ETL Kontrol Paneli ve Web Sunucusunu başlatın
python web/app.py
```

Tarayıcınızdan **[http://127.0.0.1:8050](http://127.0.0.1:8050)** adresini açın.

Dönüştürücüleri (Converter) doğrudan terminalden de çalıştırabilirsiniz:

```bash
python -m converters.mongo_converter
python -m converters.mysql_converter
```

---

## AWS EC2 / Azure VM Üzerinde Bulut Kurulumu

### Adım 1 — EC2-1 Kurulumu (MongoDB, Port `27017`)
AWS Security Group / Azure NSG üzerinden TCP `27017` portunu açın, projeyi EC2-1'e kopyalayın ve çalıştırın:
```bash
chmod +x scripts/setup_ec2_1_mongodb.sh
./scripts/setup_ec2_1_mongodb.sh
```

### Adım 2 — EC2-2 Kurulumu (MySQL, Port `3306`)
AWS Security Group / Azure NSG üzerinden TCP `3306` portunu açın, projeyi EC2-2'ye kopyalayın ve çalıştırın:
```bash
pip3 install mysql-connector-python
chmod +x scripts/setup_ec2_2_mysql.sh
./scripts/setup_ec2_2_mysql.sh
```

### Adım 3 — Ana Sunucu Kurulumu (Hadoop HDFS + Apache Hive + Apache NiFi)
Ana Linux sanal makinenizde (Ubuntu 22.04/24.04, 8 GB+ RAM önerilir):
```bash
chmod +x scripts/setup_hadoop_hive_nifi.sh
./scripts/setup_hadoop_hive_nifi.sh
source ~/.bashrc
```
Apache NiFi'yi başlatın ve `nifi/swe307_etl_flow.json` akışını içe aktarın:
```bash
$NIFI_HOME/bin/nifi.sh start
```

### Adım 4 — Canlı Bağlantı Ayarları ve HiveQL Analizleri
```bash
cp .env.example .env
# .env dosyasını düzenleyin: ETL_MODE=live, MONGO_HOST=<EC2-1-IP>, MYSQL_HOST=<EC2-2-IP>

pip3 install -r requirements.txt
./hive/run_hive_analytics.sh
python3 web/app.py
```

---

## Örnek HiveQL Analitik Sorguları

[`hive/02_analytical_queries.hql`](hive/02_analytical_queries.hql) dosyasında ve arayüzdeki HiveQL Workbench ekranında hazır olarak sunulan sorgular:
1. **Departman Maaş vs. Harcama Karşılaştırması (Çapraz Kaynak Join)** — EC2-2 MySQL `departments` & `employees` tabloları ile EC2-1 MongoDB `expenses` verisini birleştirir.
2. **En Çok Harcama Yapan Çalışanlar ve Harcama/Maaş Oranı** — Çalışanların maaşlarına göre harcama yüzdelerini sıralar.
3. **Kategori ve Onay Durumuna Göre Harcama Dağılımı** — `APPROVED` ve `PENDING` harcamaları kategori bazında özetler.
4. **Aylık Harcama Trendi (`year_month` Partition)** — 2026 ayları boyunca harcama eğilimini analiz eder.
5. **Yönetici Hiyerarşisi ve Ekip Bütçeleri** — Self-join ile her yöneticinin ekip maaşı ve ekip harcamalarını hesaplar.
6. **Unvana Göre Ücret ve Harcama Analizi** — Pozisyon bazında ortalama maaş, prim ve harcama karşılaştırması yapar.
