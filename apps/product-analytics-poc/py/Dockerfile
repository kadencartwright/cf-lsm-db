# Local analytics worker: PyIceberg (writes/commits), DuckDB (queries). Pinned.
FROM python:3.12.12-slim-bookworm
RUN pip install --no-cache-dir "pyiceberg[pyarrow]==0.12.0" "pyiceberg-core==0.10.1" "pyarrow==26.0.0" "duckdb==1.5.6" "numpy==2.3.4" "pytz==2025.2"
RUN python -c "import duckdb; c=duckdb.connect(); c.install_extension('iceberg'); c.install_extension('httpfs'); c.install_extension('avro')"
WORKDIR /app
COPY *.py /app/
CMD ["sleep", "infinity"]
