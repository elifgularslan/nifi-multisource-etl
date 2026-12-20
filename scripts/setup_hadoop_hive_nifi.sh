#!/usr/bin/env bash
# ==============================================================================
# SWE 307 Big Data Project 5 - Hadoop (HDFS) + Hive + Apache NiFi Setup
# Target OS: Ubuntu 22.04 / 24.04 LTS (Recommended: 8GB+ RAM, 2+ vCPU)
# ==============================================================================
set -euo pipefail

HADOOP_VERSION="3.3.6"
HIVE_VERSION="3.1.3"
NIFI_VERSION="1.27.0"
INSTALL_BASE="/opt/bigdata"

echo "[1/7] Installing OpenJDK 11, SSH, and utilities..."
sudo apt-get update -y
sudo apt-get install -y openjdk-11-jdk openssh-server openssh-client wget curl tar python3 python3-pip

export JAVA_HOME="/usr/lib/jvm/java-11-openjdk-amd64"
sudo mkdir -p "${INSTALL_BASE}"
sudo chown -R "$USER:$USER" "${INSTALL_BASE}"

echo "[2/7] Configuring passwordless SSH for Hadoop pseudo-distributed mode..."
if [[ ! -f "$HOME/.ssh/id_rsa" ]]; then
  ssh-keygen -t rsa -P '' -f "$HOME/.ssh/id_rsa"
  cat "$HOME/.ssh/id_rsa.pub" >> "$HOME/.ssh/authorized_keys"
  chmod 0600 "$HOME/.ssh/authorized_keys"
fi

echo "[3/7] Downloading & installing Apache Hadoop ${HADOOP_VERSION}..."
cd "${INSTALL_BASE}"
if [[ ! -d "${INSTALL_BASE}/hadoop" ]]; then
  wget -q "https://downloads.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz"
  tar -xzf "hadoop-${HADOOP_VERSION}.tar.gz"
  mv "hadoop-${HADOOP_VERSION}" hadoop
  rm -f "hadoop-${HADOOP_VERSION}.tar.gz"
fi

HADOOP_HOME="${INSTALL_BASE}/hadoop"
echo "export JAVA_HOME=${JAVA_HOME}" >> "${HADOOP_HOME}/etc/hadoop/hadoop-env.sh"

cat > "${HADOOP_HOME}/etc/hadoop/core-site.xml" <<'EOF'
<configuration>
  <property>
    <name>fs.defaultFS</name>
    <value>hdfs://localhost:9000</value>
  </property>
</configuration>
EOF

cat > "${HADOOP_HOME}/etc/hadoop/hdfs-site.xml" <<'EOF'
<configuration>
  <property>
    <name>dfs.replication</name>
    <value>1</value>
  </property>
  <property>
    <name>dfs.webhdfs.enabled</name>
    <value>true</value>
  </property>
</configuration>
EOF

echo "[4/7] Formatting HDFS NameNode & starting HDFS daemons..."
"${HADOOP_HOME}/bin/hdfs" namenode -format -nonInteractive || true
"${HADOOP_HOME}/sbin/start-dfs.sh"

"${HADOOP_HOME}/bin/hdfs" dfs -mkdir -p /user/swe307/raw/expenses
"${HADOOP_HOME}/bin/hdfs" dfs -mkdir -p /user/swe307/raw/employees
"${HADOOP_HOME}/bin/hdfs" dfs -mkdir -p /user/swe307/raw/departments
"${HADOOP_HOME}/bin/hdfs" dfs -mkdir -p /user/hive/warehouse
"${HADOOP_HOME}/bin/hdfs" dfs -chmod -R 777 /user/swe307 /user/hive/warehouse

echo "[5/7] Downloading & installing Apache Hive ${HIVE_VERSION}..."
if [[ ! -d "${INSTALL_BASE}/hive" ]]; then
  wget -q "https://downloads.apache.org/hive/hive-${HIVE_VERSION}/apache-hive-${HIVE_VERSION}-bin.tar.gz"
  tar -xzf "apache-hive-${HIVE_VERSION}-bin.tar.gz"
  mv "apache-hive-${HIVE_VERSION}-bin" hive
  rm -f "apache-hive-${HIVE_VERSION}-bin.tar.gz"
  # Fix Guava conflict between Hadoop 3.3 and Hive 3.1
  rm -f "${INSTALL_BASE}/hive/lib/guava-"*.jar
  cp "${HADOOP_HOME}/share/hadoop/common/lib/guava-"*.jar "${INSTALL_BASE}/hive/lib/"
fi

HIVE_HOME="${INSTALL_BASE}/hive"
"${HIVE_HOME}/bin/schematool" -dbType derby -initSchema || true

echo "[6/7] Downloading & installing Apache NiFi ${NIFI_VERSION}..."
if [[ ! -d "${INSTALL_BASE}/nifi" ]]; then
  wget -q "https://archive.apache.org/dist/nifi/${NIFI_VERSION}/nifi-${NIFI_VERSION}-bin.zip" || true
  if [[ -f "nifi-${NIFI_VERSION}-bin.zip" ]]; then
    sudo apt-get install -y unzip
    unzip -q "nifi-${NIFI_VERSION}-bin.zip"
    mv "nifi-${NIFI_VERSION}" nifi
    rm -f "nifi-${NIFI_VERSION}-bin.zip"
  fi
fi

echo "[7/7] Writing environment exports to ~/.bashrc..."
cat >> "$HOME/.bashrc" <<EOF

# SWE 307 Big Data Stack
export JAVA_HOME=${JAVA_HOME}
export HADOOP_HOME=${HADOOP_HOME}
export HIVE_HOME=${HIVE_HOME}
export NIFI_HOME=${INSTALL_BASE}/nifi
export PATH=\$PATH:\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin:\$HIVE_HOME/bin:\$NIFI_HOME/bin
EOF

echo "=============================================================================="
echo "Native Hadoop (HDFS :9870), Hive (:10000), and NiFi (:8080/:8443) installed!"
echo "Start NiFi:        \$NIFI_HOME/bin/nifi.sh start"
echo "Start HiveServer2: \$HIVE_HOME/bin/hiveserver2 &"
echo "=============================================================================="
