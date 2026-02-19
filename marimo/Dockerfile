FROM python:3.10-slim

WORKDIR /app

RUN pip install marimo pandas numpy matplotlib seaborn plotly pyspark boto3

COPY notebooks/ /app/notebooks/

CMD ["marimo", "run", "notebooks/exploration.ipynb", "--host", "0.0.0.0", "--port", "2718"]
