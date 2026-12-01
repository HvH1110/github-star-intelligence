#!/usr/bin/env bash
# Local test environment for the ETL, inside WSL Ubuntu. No sudo needed.
# Installs into ~/bigdata-tools: Temurin JDK 17, uv, and a Python 3.11 venv with PySpark 3.5
# (the same Spark/Python line as Dataproc image 2.2).
set -euo pipefail
T="$HOME/bigdata-tools"
mkdir -p "$T" && cd "$T"

if [ ! -d "$T/jdk" ]; then
  echo "[setup] downloading JDK 17"
  curl -fsSL -o jdk.tar.gz "https://api.adoptium.net/v3/binary/latest/17/ga/linux/x64/jdk/hotspot/normal/eclipse"
  mkdir -p jdk && tar xzf jdk.tar.gz -C jdk --strip-components=1 && rm jdk.tar.gz
fi

if [ ! -x "$T/uv/uv" ]; then
  echo "[setup] downloading uv"
  curl -fsSL -o uv.tar.gz "https://github.com/astral-sh/uv/releases/latest/download/uv-x86_64-unknown-linux-gnu.tar.gz"
  mkdir -p uv && tar xzf uv.tar.gz -C uv --strip-components=1 && rm uv.tar.gz
fi

if [ ! -x "$T/venv/bin/python" ]; then
  echo "[setup] creating Python 3.11 venv"
  "$T/uv/uv" venv --python 3.11 "$T/venv"
fi
echo "[setup] installing pyspark 3.5"
"$T/uv/uv" pip install --python "$T/venv/bin/python" "pyspark>=3.5,<3.6" pandas cassandra-driver

cat > "$T/env.sh" <<EOF
export JAVA_HOME="$T/jdk"
export PATH="\$JAVA_HOME/bin:$T/venv/bin:\$PATH"
export PYSPARK_PYTHON="$T/venv/bin/python"
export SPARK_LOCAL_DIRS="\$HOME/gha-data/spark-tmp"  # Spark temp files on disk: /tmp may be a small RAM disk
EOF
mkdir -p "$HOME/gha-data/spark-tmp"
. "$T/env.sh"
java -version 2>&1 | head -1
python -c "import pyspark; print('pyspark', pyspark.__version__)"
echo "[setup] done. Run:  source ~/bigdata-tools/env.sh"
