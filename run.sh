#!/bin/bash

# =====================================================
# GO TO PROJECT DIRECTORY
# =====================================================

cd ~/bda-aat || exit

echo "========== INSIDE PROJECT DIRECTORY =========="


# =====================================================
# START HADOOP SERVICES
# =====================================================

echo "========== STARTING HADOOP SERVICES =========="

start-dfs.sh
start-yarn.sh


# =====================================================
# REMOVE OLD LOCAL CLASS FILES + JAR
# =====================================================

echo "========== CLEANING OLD FILES =========="

rm -f *.class
rm -f bankanalytics.jar


# =====================================================
# COMPILE JAVA FILES
# =====================================================

echo "========== COMPILING JAVA FILES =========="

javac -classpath `hadoop classpath` -d . \
AvgTxnMapper.java \
AvgTxnReducer.java \
TopNReducer.java \
MainDriver.java

if [ $? -ne 0 ]; then
    echo "JAVA COMPILATION FAILED"
    exit 1
fi


# =====================================================
# CREATE JAR FILE
# =====================================================

echo "========== CREATING JAR FILE =========="

jar -cvf bankanalytics.jar *.class

if [ $? -ne 0 ]; then
    echo "JAR CREATION FAILED"
    exit 1
fi


# =====================================================
# REMOVE OLD HDFS INPUT/OUTPUT FOLDERS
# =====================================================

echo "========== REMOVING OLD HDFS DIRECTORIES =========="

hdfs dfs -rm -r -f /inputaat
hdfs dfs -rm -r -f /outputaat
hdfs dfs -rm -r -f /outputaat_topn


# =====================================================
# CREATE NEW HDFS INPUT DIRECTORY
# =====================================================

echo "========== CREATING HDFS INPUT DIRECTORY =========="

hdfs dfs -mkdir /inputaat


# =====================================================
# UPLOAD CSV FILE TO HDFS
# =====================================================

echo "========== UPLOADING CSV FILE =========="

hdfs dfs -put cleaned_transactions.csv /inputaat

if [ $? -ne 0 ]; then
    echo "CSV UPLOAD FAILED"
    exit 1
fi


# =====================================================
# VERIFY FILE UPLOAD
# =====================================================

echo "========== VERIFYING INPUT DIRECTORY =========="

hdfs dfs -ls /inputaat


# =====================================================
# RUN MAPREDUCE JOB
# =====================================================

echo "========== RUNNING MAPREDUCE JOB =========="

hadoop jar bankanalytics.jar MainDriver \
/inputaat/cleaned_transactions.csv \
/outputaat \
/outputaat_topn

if [ $? -ne 0 ]; then
    echo "MAPREDUCE JOB FAILED"
    exit 1
fi


# =====================================================
# DISPLAY MAIN OUTPUT
# =====================================================

echo ""
echo "========== MAIN ANALYTICS OUTPUT =========="

hdfs dfs -cat /outputaat/part-r-00000


# =====================================================
# DISPLAY TOP N OUTPUT
# =====================================================

echo ""
echo "========== TOP N CUSTOMERS =========="

hdfs dfs -cat /outputaat_topn/part-r-00000


echo ""
echo "========== SCRIPT COMPLETED SUCCESSFULLY =========="