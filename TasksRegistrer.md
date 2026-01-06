
1. Setup - Status: Done

<font color="green">● Create a Google Cloud Platform (GCP) bucket to store
the daily CSV files. </font>

<font color="green">● Set up an Apache Airflow environment and ensure
GCP and Dataproc plugins/hooks are available </font>


2. DAG Configuration - Status: Done

<font color="green">● Create a new DAG gcp_dataproc_pyspark_dag. </font>

<font color="green">● Schedule the DAG to run once a day. </font>

<font color="green">● Ensure catchup is set to False: catchup=False. </font>


3. File Sensor Task - Status: Done

<font color="green">● Add a GCSObjectExistenceSensor task to check for
the presence of the daily CSV file in the GCP bucket. </font>

<font color="green">● Configure the task to poke for the file every 5 minutes
for a maximum of 12 hours. </font>


4. Dataproc Cluster Creation Task - Status: Done

<font color="green">● Use the DataprocClusterCreateOperator to create a
new Dataproc cluster. </font>

<font color="green">● Define and configure the cluster specifications as
needed. </font>


5. PySpark Job Execution Task - Status: Pendient

<font color="red">
● Upload your PySpark script to GCP (either in a bucket
or Cloud Storage).

● Use the DataProcPySparkOperator to execute the
PySpark script on the created Dataproc cluster.

● The PySpark script should:

    ○ Read the daily CSV file from the GCP bucket.
    
    ○ Perform some logical transformations on the
    data.
    
    ○ Write the transformed data into a Hive table.
</font>


6. Dataproc Cluster Deletion Task - Status: Done

<font color="green">● Use the DataprocClusterDeleteOperator to delete the
Dataproc cluster once the PySpark job is successfully
completed. </font>

7. DAG Dependency Configuration:

<font color="green">● Set the task dependencies using the set_upstream and
set_downstream methods or the bitshift operators (>>
and <<).

● Ensure that the DAG tasks run in the correct sequence. </font>  

<br></br>

<center>Evaluation Criteria</center><br></br>

<font color="green">● Proper configuration and structuring of the Airflow DAG. </font>

<font color="red">● Successful execution and scheduling of the DAG. </font>

<font color="red">● Correct sensing of the daily CSV file. </font>

<font color="red">● Successful creation and deletion of the Dataproc cluster. </font>

<font color="red">● Successful execution of the PySpark job with the desired transformation. </font>

<font color="red">● Proper writing of the transformed data to the Hive table. </font>

<br></br>

Tips:

<font color="red">● Remember to configure the necessary GCP connection in
the Airflow web UI. </font>

<font color="red">● Ensure you handle exceptions and potential issues in the
workflow, such as cluster creation failures or script execution
errors. </font>

<font color="red">● Log important steps and outputs for easier debugging. </font>

<br></br>

Submission:

<font color="red">● Submit the DAG python file (gcp_dataproc_pyspark_dag.py).</font>

<font color="red">● Provide a brief report explaining the workflow, any
challenges faced, and their solutions.</font>

<font color="red">● Include screenshots of the successful DAG runs and the
resulting data in the Hive table.</font>