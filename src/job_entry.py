# Databricks notebook source
# Ponto de entrada do job. Na Free Edition (serverless), spark_python_task não consegue ler
# arquivos do Workspace, mas notebook_task sim; a lógica continua em pipeline.py/transforms.py.
from pipeline import main

main([
    "--catalog", dbutils.widgets.get("catalog"),
    "--schema", dbutils.widgets.get("schema"),
    "--source", dbutils.widgets.get("source"),
])
