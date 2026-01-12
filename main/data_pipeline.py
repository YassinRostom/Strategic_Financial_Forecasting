from main.etl.etl_main import etl
from main.ml.ml_workflow import ml_workflow

# Orchestration libraries
from prefect import flow, task
from main.etl.prefect_log import logger

@flow
def pipeline():
    etl()
    ml_workflow(ml_train=False)

if __name__ == "__main__":
    pipeline.serve(name="data-pipeline-deployment",interval=300) # Auto-run every 5 minutes
    # pipeline()