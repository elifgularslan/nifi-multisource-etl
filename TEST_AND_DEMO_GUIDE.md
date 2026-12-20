# SWE 307 Big Data Project 5 — Test, Doğrulama ve Sunum Kanıt Rehberi

Bu rehber, derste veya sunum sırasında hocanın **ödev PDF'indeki Şekil 1 (Figure 1) mimari diyagramındaki her bir kutuyu ve veri akışını** tek tek sorgulaması durumunda, hem **terminal** hem de **web arayüzü** üzerinden adım adım nasıl kanıt göstereceğinizi anlatır.

---

## Sunuma Hazırlık (Başlamadan 1 Dakika Önce)

Proje klasörüne girip web kontrol panelini başlatın:

```powershell
cd C:\Users\arsla\.gemini\antigravity\scratch\swe307-nifi-etl
python web/app.py
```

Tarayıcıda **`http://127.0.0.1:8050`** adresini açık tutun. İkinci bir terminal penceresini de canlı komut kanıtları için yanınızda hazır bulundurun.

---

## Şekil 1 Mimari Adım Adım Kanıt Akışı

Aşağıdaki 7 adım, ödev PDF'indeki **Figure 1** diyagramının soldan sağa tam sırasıdır:

```text
[EC2-1 MongoDB :27017] ──► [Converter 1] ──┐
                                           ├──► [Apache NiFi] ──► [Hadoop HDFS] ◄── [Apache Hive] ──► [HiveQL Analytics]
[EC2-2 MySQL   :3306 ] ──► [Converter 2] ──┘
```

---

### Adım 1 — EC2-1: MongoDB (`Port 27017` · DB: `Expenses`)

**Amaç:** İlk kaynak sistemin NoSQL (BSON/JSON) formatında harcama verisi tuttuğunu ve `27017` portundan hizmet verdiğini kanıtlamak.

- **Arayüz Kanıtı:**
  1. **Architecture & Overview** sekmesinde sol üstteki `EC2-1 · PORT 27017 / MongoDB` düğümünü (`28 documents`) ve üstteki `$21,508.39` KPI kartını gösterin.
  2. **Employees & Expenses** sekmesine geçip alttaki **EC2-1 MongoDB · Expenses Ledger** tablosunda `EXP-1001` – `EXP-1028` kayıtlarını gösterin.
- **Terminal Kanıtı (Yerel Veri & EC2 Kurulumu):**
  ```powershell
  # Ham JSON veri setinin ilk kaydını göster
  python -c "import json; d=json.load(open('data/expenses.json')); print('Toplam belge:', len(d)); print(json.dumps(d[0], indent=2))"
  ```
  - *Gerçek EC2-1 makinesi açıksa:*
    ```bash
    # Port 27017 dinliyor mu?
    ss -tlnp | grep 27017
    # MongoDB içindeki kayıt sayısı ve örnek belge
    mongosh Expenses --eval "db.expenses.countDocuments(); db.expenses.findOne()"
    ```
- **Hocanın Sorabileceği Soru:** *"MongoDB'deki harcamalar MySQL'deki çalışanlarla nasıl eşleşiyor?"*
  - **Cevap:** Her harcama belgesinde `empno` ve `deptno` anahtar alanları var. Hive aşamasında bu ortak anahtarlar üzerinden MySQL'den gelen `employees` ve `departments` tablolarıyla cross-source `JOIN` yapıyoruz.

---

### Adım 2 — EC2-2: MySQL (`Port 3306` · DB: `Employee`)

**Amaç:** İkinci kaynak sistemin ilişkisel SQL formatında (`emp.csv` ve `dept.csv`, ayrıca çalışan görselleri `smith.jpg`–`miller.jpg`) veri tuttuğunu ve `3306` portundan hizmet verdiğini kanıtlamak.

- **Arayüz Kanıtı:**
  1. **Architecture & Overview** sekmesinde `EC2-2 · PORT 3306 / MySQL` düğümünü (`14 emps · 4 depts`) gösterin.
  2. **Employees & Expenses** sekmesinde 14 çalışanın görselleriyle birlikte (`KING`, `SCOTT`, `SMITH`, vb.) eksiksiz listelendiğini gösterin.
- **Terminal Kanıtı:**
  ```powershell
  # Ödevdeki emp.csv ve dept.csv dosyalarının satır sayılarını ve KING satırındaki \000 anomalisini göster
  python -c "print(open('data/dept.csv').read()); print('---'); print('\n'.join(open('data/emp.csv').read().splitlines()[:10]))"
  ```
  - *Gerçek EC2-2 makinesi açıksa:*
    ```bash
    # Port 3306 dinliyor mu?
    ss -tlnp | grep 3306
    # MySQL tabloları ve kayıt sayıları
    mysql -u swe307_user -pswe307_password -e "USE Employee; SELECT COUNT(*) AS emp_cnt FROM emp; SELECT COUNT(*) AS dept_cnt FROM dept; SELECT * FROM emp WHERE ename='KING';"
    ```
- **Hocanın Sorabileceği Soru:** *"emp.csv içindeki bozuk/eksik alanları (`KING` satırındaki `\000`, boş `comm` değerleri, `17-DEC-1980` tarihleri) nasıl ele aldınız?"*
  - **Cevap:** Bunları doğrudan **Converter 2** aşamasında yakalayıp temizliyoruz (Adım 3'te canlı loglarla gösteriyoruz).

---

### Adım 3 — Converter 1 (MongoDB → NiFi) ve Converter 2 (MySQL → NiFi)

**Amaç:** Farklı iki kaynaktan gelen heterojen verilerin (BSON/JSON ve Relational SQL/CSV) Apache NiFi'ye girmeden önce tek tip, şema doğrulamalı formata (NDJSON + Hive-uyumlu CSV) dönüştürüldüğünü kanıtlamak.

- **Arayüz Kanıtı:**
  1. Sağ üstten **▶ Run ETL Pipeline** butonuna tıklayın (canlı yeniden çalışır ve yeni `RUN-...` kaydı oluşur).
  2. **Converters & NiFi Flow** sekmesine geçin.
  3. Üstteki iki kartta gerçek dönüşüm loglarını gösterin:
     - **EC2-1 MongoDB Extract & Convert:** `_id` temizliği, `year_month` (`YYYY-MM`) partition sütunu türetilmesi, açıklamalardaki virgüllerin CSV/Hive SerDe için temizlenmesi.
     - **EC2-2 MySQL Extract & Convert:** `KING` için `\000` → `NULL` dönüşümü, 10 eksik `comm` alanının `0.00` yapılması, `total_comp = sal + comm` hesaplanması, 14 tarihin `DD-MON-YYYY` → ISO-8601 (`YYYY-MM-DD`) çevrilmesi.
- **Terminal Kanıtı (Her İki Converter'ı Bağımsız Çalıştırma):**
  ```powershell
  python -m converters.mongo_converter
  python -m converters.mysql_converter
  ```
  - **Beklenen Çıktı:**
    ```text
    [MongoConverter] 28 docs converted in ...ms (simulated:mongodb://127.0.0.1:27017/Expenses)
    [MySQLConverter] 14 emps + 4 depts converted in ...ms (simulated:mysql://127.0.0.1:3306/Employee)
    ```
  - KING kaydının temizlendiğini terminalden tek satırda kanıtlamak için:
    ```powershell
    python -c "from converters.mysql_converter import run_mysql_converter; r=run_mysql_converter(); king=[e for e in r['employees'] if e['ename']=='KING'][0]; print(king)"
    ```
    Çıktıda `'mgr': None`, `'hiredate': '1981-11-17'`, `'comm': 0.0`, `'total_comp': 5000.0` net olarak görünür.

---

### Adım 4 — Apache NiFi Akış Orkestrasyonu

**Amaç:** İki Converter'dan gelen akışların Apache NiFi işlemcileri üzerinden geçirilip doğrulandığını ve HDFS'e yönlendirildiğini kanıtlamak.

- **Arayüz Kanıtı:**
  1. **Converters & NiFi Flow** sekmesinde **Apache NiFi Flow & PutHDFS** kartını (46 FlowFile, 5 dosya, 21.448 byte) gösterin.
  2. Sol alttaki **Apache NiFi Flow Definition (`swe307_etl_flow.json`)** tablosunda tüm işlemcileri gösterin:
     - `GetMongo` (EC2-1 :27017) → `JoltTransformJSON` → `ConvertRecord` → `PutHDFS`
     - `ExecuteSQL` (EC2-2 :3306) → `ConvertAvroToJSON` → `JoltTransformJSON` → `PutHDFS`
  3. Sağ alttaki **Recent ETL Execution History** tablosunda az önce çalıştırdığınız `RUN-...` kaydının `SUCCEEDED` olduğunu gösterin.
- **Terminal Kanıtı:**
  ```powershell
  # NiFi Flow tanımındaki tüm işlemci ve bağlantıları listele
  python -c "import json; f=json.load(open('nifi/swe307_etl_flow.json'))['flowContents']; print('Processors:', [p['name'] for p in f['processors']]); print('Connections:', len(f['connections']))"
  ```
  - *Gerçek NiFi sunucusu açıksa:* Tarayıcıda `http://<NIFI_HOST>:8080/nifi` adresinde import edilmiş `SWE307_Project5_MultiSource_ETL_to_HDFS` process group'unu gösterin.

---

### Adım 5 — Hadoop HDFS Depolama (`/user/swe307/`)

**Amaç:** Apache NiFi'nin `PutHDFS` işlemcisiyle hem ham (`raw/*.ndjson`) hem işlenmiş (`curated/*.csv`) verileri HDFS dizin yapısına yazdığını kanıtlamak.

- **Arayüz Kanıtı:**
  1. **Hadoop HDFS Explorer** sekmesine geçin.
  2. Listelenen 5 dosyayı gösterin:
     - `/user/swe307/raw/expenses/expenses.ndjson`
     - `/user/swe307/curated/expenses/expenses.csv`
     - `/user/swe307/raw/employees/emp.ndjson`
     - `/user/swe307/curated/employees/emp.csv`
     - `/user/swe307/curated/departments/dept.csv`
  3. Tablodan herhangi bir satıra tıklayıp alttaki **HDFS Block Preview** panelinde dosya içeriğinin canlı önizlemesini gösterin.
- **Terminal Kanıtı:**
  ```powershell
  # Yerel HDFS staging yansımasındaki dosyaları ve boyutlarını göster
  dir /s staging_hdfs\hdfs
  ```
  - *Gerçek Hadoop/HDFS kümesi açıksa:*
    ```bash
    hdfs dfs -ls -R /user/swe307
    hdfs dfs -head /user/swe307/curated/employees/emp.csv
    hdfs dfs -head /user/swe307/curated/expenses/expenses.csv
    ```

---

### Adım 6 — Apache Hive (`swe307_analytics` External Tables)

**Amaç:** HDFS üzerindeki `curated/` dosyalarının kopyalanmadan **Hive External Table** olarak şemalandırıldığını ve çapraz kaynak birleşik görünüm (`vw_employee_expense_summary`) oluşturulduğunu kanıtlamak.

- **Terminal Kanıtı:**
  ```powershell
  # Hive DDL dosyasındaki tabloları ve HDFS LOCATION satırlarını göster
  findstr /I "CREATE LOCATION" hive\01_create_tables.hql
  ```
  - *Gerçek Hive kümesi açıksa:*
    ```bash
    hive -f hive/01_create_tables.hql
    hive -e "USE swe307_analytics; SHOW TABLES; DESCRIBE FORMATTED expenses;"
    ```
- **Hocanın Sorabileceği Soru:** *"Neden Managed Table yerine External Table kullandınız?"*
  - **Cevap:** Veriler HDFS'e Apache NiFi tarafından yazılıyor. External Table sayesinde Hive tablosu drop edilse bile HDFS'teki `/user/swe307/curated/*` ham/işlenmiş veriler silinmez; NiFi yeni dosya yazdığında Hive anında güncel veriyi okur.

---

### Adım 7 — Analytical Work with HiveQL (Çapraz Kaynak Analizi)

**Amaç:** EC2-1 (MongoDB Expenses) ve EC2-2 (MySQL Employee/Dept) verilerinin Hadoop/Hive üzerinde birleştirilerek gerçek iş değeri üreten analitik sorgularla analiz edildiğini kanıtlamak.

- **Arayüz Kanıtı:**
  1. **HiveQL Analytics** sekmesine geçin.
  2. Üstteki 6 hazır sorgu butonundan özellikle şu üçünü sırayla tıklayıp sonuçları gösterin:
     - **Department Payroll vs. Expenses (Cross-Source Join):** MySQL `departments` + `employees` ile MongoDB `expenses` tablolarını birleştirir (`RESEARCH: $7,405.99`, `SALES: $7,262.15`, `ACCOUNTING: $6,840.25`, `OPERATIONS: $0`).
     - **Top Employee Spenders & Expense-to-Salary Ratio:** En çok harcama yapan çalışanları maaşlarına oranıyla sıralar.
     - **Manager Span of Control & Team Budgets:** Self-join ile yöneticilerin ekip maaş ve ekip harcamalarını hesaplar.
  3. **Canlı Kanıt (Önemli!):** Editöre kendi küçük sorgunuzu yazıp **▶ Execute HiveQL** butonuna basın (örneğin sadece `PENDING` harcamaları getirin):
     ```sql
     SELECT e.ename, e.dname, x.category, x.amount_usd, x.status
     FROM expenses x
     JOIN employees e ON x.empno = e.empno
     WHERE x.status = 'PENDING'
     ORDER BY x.amount_usd DESC;
     ```
- **Terminal Kanıtı (REST API & Hive CLI):**
  ```powershell
  # Çalışan sunucuya terminalden HiveQL sorgusu gönderip sonucu JSON olarak al
  python -c "import urllib.request, json; req=urllib.request.Request('http://127.0.0.1:8050/api/hiveql', data=json.dumps({'sql':'SELECT dname, COUNT(*) AS cnt, ROUND(SUM(sal),2) AS payroll FROM employees GROUP BY dname ORDER BY payroll DESC'}).encode(), headers={'Content-Type':'application/json'}); print(json.dumps(json.loads(urllib.request.urlopen(req).read()), indent=2))"
  ```
  - *Gerçek Hive kümesi açıksa:*
    ```bash
    ./hive/run_hive_analytics.sh
    ```

---

## Hızlı Kontrol Listesi (Sunum Öncesi 30 Saniye)

| # | Kontrol Edilecek Nokta | Beklenen Sonuç |
|---|---|---|
| 1 | `python web/app.py` çalışıyor mu? | `http://127.0.0.1:8050` açılıyor |
| 2 | `GET /api/health` | `{"status": "healthy", "service": "swe307-etl-dashboard"}` |
| 3 | **Run ETL Pipeline** butonu | Yeni `RUN-...` kaydı, `SUCCEEDED`, 46 toplam kayıt, 5 HDFS dosyası |
| 4 | **HDFS Explorer** tıklama önizlemesi | NDJSON ve CSV ilk 6 satır görünüyor |
| 5 | **HiveQL Analytics** özel sorgu | `SELECT ...` sorgusu milisaniyeler içinde tablo döndürüyor |
| 6 | **Employees & Expenses** görselleri | 14 çalışanın JPG avatarı (`smith.jpg`–`miller.jpg`) eksiksiz yükleniyor |
