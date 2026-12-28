# Image unique utilisée par le master, les deux workers et Jupyter.
# Même image partout = mêmes versions de Java, Python et Spark pour le driver et les executors.
# Base : image officielle Apache Spark 4.1.3 (Ubuntu 22.04, Java 17, Python 3.10), amd64 et arm64.
FROM apache/spark:4.1.3-scala2.13-java17-python3-ubuntu

USER root

COPY requirements-jupyter.txt /tmp/requirements-jupyter.txt

RUN set -ex; \
    python3 -m pip install --no-cache-dir -r /tmp/requirements-jupyter.txt; \
    # Lien stable vers la bibliothèque py4j fournie avec Spark (son numéro de version change selon Spark)
    ln -s "$(ls /opt/spark/python/lib/py4j-*-src.zip | head -n 1)" /opt/spark/python/lib/py4j-src.zip; \
    # Dossier personnel pour l'utilisateur non privilégié « spark » (Jupyter y écrit sa configuration)
    mkdir -p /home/spark /opt/kit; \
    chown -R spark:spark /home/spark /opt/kit

ENV HOME=/home/spark \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-src.zip \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    PATH=/opt/spark/bin:/opt/spark/sbin:${PATH}

WORKDIR /opt/kit

# On reste un utilisateur non privilégié (uid 185) dans tous les conteneurs.
USER spark