ARG BUILD_FROM
FROM $BUILD_FROM

RUN pip install --no-cache-dir \
    "paho-mqtt>=2.1,<3" \
    "requests>=2.32,<3"

COPY run.sh /run.sh
COPY app.py /app.py

RUN chmod a+x /run.sh

CMD [ "/run.sh" ]
