ARG BASE
FROM ${BASE}
RUN python -m pip install --no-cache-dir boto3==1.37.38 deltalake==0.22.3 xxhash==3.5.0 pandas==2.3.3
