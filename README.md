```bash
pip install pandas==2.3.0 duckdb==1.3.1 sqlalchemy==2.0.41 pymongo==4.13.2 pyarrow==22.0.0 psycopg2-binary==2.9.11
```
Install MLflow for agent tracing:
```bash
pip install mlflow # install MLflow
mlflow server --port 5000 # start the server
pip install langgraph langchain-openai 'mlflow[genai]' # integrate with langgraph
```
