@echo off
cd /d "C:\spark-4.3.0-bin-hadoop3" || (
    echo ERROR: Could not change directory to C:\spark
    exit /b 1
)

call "bin\spark-class.cmd" org.apache.spark.deploy.history.HistoryServer