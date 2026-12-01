# Kitin Spark imajı + pymongo: akış işi foreachBatch içinden MongoDB'ye upsert eder.
# Neden MongoDB Spark Connector değil: uyarının İLK tespit anını korumak için $setOnInsert gerekiyor; bağlayıcı bunu vermiyor.
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu
USER root
RUN pip3 install --no-cache-dir pymongo==4.10.1
