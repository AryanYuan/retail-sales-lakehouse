# Databricks notebook source
from pyspark.sql import functions as F

df = spark.range(1, 11)

display(df)
