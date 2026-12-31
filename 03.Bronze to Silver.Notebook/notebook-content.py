# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "76c00469-feba-4b96-aa88-0e21b6da9fa1",
# META       "default_lakehouse_name": "LH_silver",
# META       "default_lakehouse_workspace_id": "480d2311-5dbd-40f1-baf8-e993283da897",
# META       "known_lakehouses": [
# META         {
# META           "id": "76c00469-feba-4b96-aa88-0e21b6da9fa1"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

today_date = "2026-11-08"
workspace = "fabric_DEV"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from delta.tables import DeltaTable
from pyspark.sql.functions import *

fabric_bronze_path = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/LH_bronze.Lakehouse/Tables/bronze/bronze_data"
df= spark.read.format('delta').load(fabric_bronze_path).filter(col(('processing_date')) == str(today_date))
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Count of the rows before droping duplicate :",df.count())
df_nodups = df.dropDuplicates()
print("Count of the rows after droping duplicate :",df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("count before droping the critical data : ",df_nodups.count())
df_dropped = df_nodups.dropna(subset=['Student_ID','Course_ID','Enrollment_Date'])
print("count after droping the critical data : ",df_dropped.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# *2 Filled the row with default value*

# CELL ********************

df_filled = df_dropped.fillna({
                        "Age": 0,
                        "Gender": "Unknown",
                        "Status": "In-progress",
                        "Final_Grade": "N/A",
                        "Attendance_Rate": 0.0,
                        "Time_Spent_on_Course_hrs": 0.0,
                        "Assignments_Completed": 0,
                        "Quizzes_Completed": 0,
                        "Forum_Posts": 0,
                        "Messages_Sent": 0,
                        "Quiz_Average_Score": 0.0,
                        "Assignment_Average_Score": 0.0,
                        "Project_Score": 0.0,
                        "Extra_Credit": 0.0,
                        "Overall_Performance": 0.0,
                        "Feedback_Score": 0.0,
                        "Parent_Involvement": "Unknown",
                        "Demographic_Group": "Unknown",
                        "Internet_Access": "Unknown",
                        "Learning_Disabilities": "Unknown",
                        "Preferred_Learning_Style": "Unknown",
                        "Language_Proficiency": "Unknown",
                        "Participation_Rate": "Unknown",
                        "Completion_Time_Days": 0,
                        "Performance_Score": 0.0,
                        "Course_Completion_Rate": 0.0,
                        "Completion_Date": "12/31/9999"
                    })


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 3 Standerdarised that format

# CELL ********************

from pyspark.sql.functions import *
df_format = df_filled.withColumn("Enrollment_Date",to_date(col("Enrollment_Date"),'M/d/yyyy'))\
                     .withColumn("Completion_Date",to_date(col("Completion_Date"),'M/d/yyyy'))  
display(df_format)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Check for logical consistency
#  ##### Completion_Date > Enrollment_Date


# CELL ********************

df_consistent = df_format.filter(col("Completion_Date") >= col("Enrollment_Date"))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Business Transformations

# MARKDOWN ********************

# #### 01. Completiom_Time_Days
# ##### Logic completion_time_days = Completion_Date-Enrollment_Date

# MARKDOWN ********************

# ##### 

# CELL ********************

df_days = df_consistent.withColumn("Completion_days",(col("Completion_Date")-col("Enrollment_Date")).cast("int"))
display(df_days)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### 02 Performance_Score

# MARKDOWN ********************

# logic : (Quiz_Avg_score * 0.2)+(Assignment_Avg_Score * 0.2)+(Project_score * 0.1)

# CELL ********************

df_score = df_days.withColumn("Performance_score",round(
                                                        (col("Quiz_Average_Score")* 0.2) +
                                                        (col("Assignment_Average_Score") * 0.2) +
                                                        (col("Project_Score") * 0.1)
                                                        ,2
)
                                    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### 03. Course_Completion_Rate
# ##### login : if(Completion_Time_Days >= 90)

# CELL ********************

df_Completion = df_score.withColumn("Course_Completion_Rate",when(col("Completion_days") <= 90 ,"OnTime").otherwise("Delayed"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df_Completion)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### view out the cleaned data and transformed data

# CELL ********************

df_Completion.createOrReplaceTempView('new_data')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Create the silver table and create the view data

# CELL ********************

fabric_silver_path = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/LH_silver.Lakehouse/Tables/silver_data"
try:
    print("Read the data from the silver table")
    spark.read.format("delta").load(fabric_silver_path).createOrReplaceTempView("silver_data")
except:
    print("if the data is no available ,create the silver data table ")
    create_table = f"""
    CREATE TABLE IF NOT EXISTS silver_data(
                    Student_ID STRING,
                    Name STRING,
                    Age INT NOT NULL,
                    Gender STRING NOT NULL,
                    Grade_Level STRING,
                    Course_ID STRING,
                    Course_Name STRING,
                    Enrollment_Date DATE,
                    Completion_Date DATE,
                    Status STRING NOT NULL,
                    Final_Grade STRING NOT NULL,
                    Attendance_Rate DOUBLE NOT NULL,
                    Time_Spent_on_Course_hrs DOUBLE NOT NULL,
                    Assignments_Completed INT NOT NULL,
                    Quizzes_Completed INT NOT NULL,
                    Forum_Posts INT NOT NULL,
                    Messages_Sent INT NOT NULL,
                    Quiz_Average_Score DOUBLE NOT NULL,
                    Assignment_Scores STRING,
                    Assignment_Average_Score DOUBLE NOT NULL,
                    Project_Score DOUBLE NOT NULL,
                    Extra_Credit DOUBLE NOT NULL,
                    Overall_Performance DOUBLE NOT NULL,
                    Feedback_Score DOUBLE NOT NULL,
                    Parent_Involvement STRING NOT NULL,
                    Demographic_Group STRING NOT NULL,
                    Internet_Access STRING NOT NULL,
                    Learning_Disabilities STRING NOT NULL,
                    Preferred_Learning_Style STRING NOT NULL,
                    Language_Proficiency STRING NOT NULL,
                    Participation_Rate STRING NOT NULL,
                    Completion_Time_Days INT NOT NULL,
                    Performance_score DOUBLE,
                    Course_Completion_Rate STRING NOT NULL,
                    processing_date DATE,
                    Completion_days INT 
                    )
                    """
spark.sql(create_table)
spark.read.format("delta").load(fabric_silver_path).createOrReplaceTempView("silver_data")

    


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Upsert logic to write the data in silver data 

# CELL ********************

sql_statement = f"""
                    MERGE INTO silver_data as target
                    USING new_data as source
                    on target.Student_ID = source.Student_ID AND target.Course_ID = source.Course_ID

                    WHEN MATCHED THEN
                        UPDATE SET 
                            target.Student_ID = source.Student_ID,
                            target.Name = source.Name,
                            target.Age = source.Age,
                            target.Gender = source.Gender,
                            target.Grade_Level = source.Grade_Level,
                            target.Course_ID = source.Course_ID,
                            target.Course_Name = source.Course_Name,
                            target.Enrollment_Date = source.Enrollment_Date,
                            target.Completion_Date = source.Completion_Date,
                            target.Status = source.Status,
                            target.Final_Grade = source.Final_Grade,
                            target.Attendance_Rate = source.Attendance_Rate,
                            target.Time_Spent_on_Course_hrs = source.Time_Spent_on_Course_hrs,
                            target.Assignments_Completed = source.Assignments_Completed,
                            target.Quizzes_Completed = source.Quizzes_Completed,
                            target.Forum_Posts = source.Forum_Posts,
                            target.Messages_Sent = source.Messages_Sent,
                            target.Quiz_Average_Score = source.Quiz_Average_Score,
                            target.Assignment_Scores = source.Assignment_Scores,
                            target.Assignment_Average_Score = source.Assignment_Average_Score,
                            target.Project_Score = source.Project_Score,
                            target.Extra_Credit = source.Extra_Credit,
                            target.Overall_Performance = source.Overall_Performance,
                            target.Feedback_Score = source.Feedback_Score,
                            target.Parent_Involvement = source.Parent_Involvement,
                            target.Demographic_Group = source.Demographic_Group,
                            target.Internet_Access = source.Internet_Access,
                            target.Learning_Disabilities = source.Learning_Disabilities,
                            target.Preferred_Learning_Style = source.Preferred_Learning_Style,
                            target.Language_Proficiency = source.Language_Proficiency,
                            target.Participation_Rate = source.Participation_Rate,
                            target.Completion_Time_Days = source.Completion_Time_Days,
                            target.Performance_score = source.Performance_score,
                            target.Course_Completion_Rate = source.Course_Completion_Rate,
                            target.processing_date = source.processing_date,
                            target.Completion_days = source.Completion_days

                    WHEN NOT MATCHED THEN
                        INSERT (Student_ID,
                                Name,
                                Age,
                                Gender,
                                Grade_Level,
                                Course_ID,
                                Course_Name,
                                Enrollment_Date,
                                Completion_Date,
                                Status,
                                Final_Grade,
                                Attendance_Rate,
                                Time_Spent_on_Course_hrs,
                                Assignments_Completed,
                                Quizzes_Completed,
                                Forum_Posts,
                                Messages_Sent,
                                Quiz_Average_Score,
                                Assignment_Scores,
                                Assignment_Average_Score,
                                Project_Score,
                                Extra_Credit,
                                Overall_Performance,
                                Feedback_Score,
                                Parent_Involvement,
                                Demographic_Group,
                                Internet_Access,
                                Learning_Disabilities,
                                Preferred_Learning_Style,
                                Language_Proficiency,
                                Participation_Rate,
                                Completion_Time_Days,
                                Performance_score,
                                Course_Completion_Rate,
                                processing_date,
                                Completion_days
                        )    
                        VALUES
                        (source.Student_ID,
                        source.Name,
                        source.Age,
                        source.Gender,
                        source.Grade_Level,
                        source.Course_ID,
                        source.Course_Name,
                        source.Enrollment_Date,
                        source.Completion_Date,
                        source.Status,
                        source.Final_Grade,
                        source.Attendance_Rate,
                        source.Time_Spent_on_Course_hrs,
                        source.Assignments_Completed,
                        source.Quizzes_Completed,
                        source.Forum_Posts,
                        source.Messages_Sent,
                        source.Quiz_Average_Score,
                        source.Assignment_Scores,
                        source.Assignment_Average_Score,
                        source.Project_Score,
                        source.Extra_Credit,
                        source.Overall_Performance,
                        source.Feedback_Score,
                        source.Parent_Involvement,
                        source.Demographic_Group,
                        source.Internet_Access,
                        source.Learning_Disabilities,
                        source.Preferred_Learning_Style,
                        source.Language_Proficiency,
                        source.Participation_Rate,
                        source.Completion_Time_Days,
                        source.Performance_score,
                        source.Course_Completion_Rate,
                        source.processing_date,
                        source.Completion_days
                        )
                        """
spark.sql(sql_statement).show()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM LH_silver.silver_data LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
