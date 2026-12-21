#!/usr/bin/env python
# coding: utf-8

# In[1]:


import sys

print("Python version:", sys.version)
print("Python executable:", sys.executable)


# In[1]:


import pyspark

print("PySpark version:", pyspark.__version__)


# In[2]:


from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Yelp_Business_Intelligence") \
    .master("local[*]") \
    .getOrCreate()

print("Spark version:", spark.version)
print("Spark session created successfully!")


# In[1]:


import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

print("Python utilisé :", sys.executable)


# In[2]:


from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Yelp_Business_Intelligence") \
    .master("local[*]") \
    .config("spark.driver.host", "127.0.0.1") \
    .config("spark.driver.bindAddress", "127.0.0.1") \
    .getOrCreate()

print("Spark version:", spark.version)


# In[4]:


import sys
import os
import subprocess

print("Python executable:", sys.executable)
print("Python version:", sys.version)
print("PYSPARK_PYTHON:", os.environ.get("PYSPARK_PYTHON"))

result = subprocess.run(
    [sys.executable, "-c", "print('Python worker test successful')"],
    capture_output=True,
    text=True
)

print("Return code:", result.returncode)
print("Output:", result.stdout)
print("Error:", result.stderr)


# In[1]:


import os
import sys
import pyspark

print("Python:", sys.executable)
print("PySpark:", pyspark.__version__)
print("Worker:", os.environ.get("PYSPARK_PYTHON"))


# In[3]:


import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

print("Python configured:", sys.executable)
print("Worker:", os.environ["PYSPARK_PYTHON"])


# In[4]:


from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Yelp_Business_Intelligence") \
    .master("local[*]") \
    .config("spark.driver.host", "127.0.0.1") \
    .config("spark.driver.bindAddress", "127.0.0.1") \
    .getOrCreate()

print("Spark version:", spark.version)
print("Spark session created successfully!")


# In[5]:


print("Number of partitions:", spark.range(5).count())


# In[1]:


import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Yelp_Business_Intelligence") \
    .master("local[*]") \
    .config("spark.driver.host", "127.0.0.1") \
    .config("spark.driver.bindAddress", "127.0.0.1") \
    .getOrCreate()


# In[2]:


print("Spark version:", spark.version)
print(spark.range(5).count())


# In[3]:


data = [
    ("Restaurant A", 4.5),
    ("Restaurant B", 3.8),
    ("Restaurant C", 4.9)
]

df = spark.createDataFrame(data, ["business_name", "stars"])

df.show()


# In[4]:


import os

print(os.listdir(r"C:\Users\lenovo\Yelp_Business_Intelligence"))


# In[5]:


import os

data_path = r"C:\Users\lenovo\Yelp_Business_Intelligence\data"

print(os.listdir(data_path))


# In[6]:


import os

for folder in ["raw", "processed"]:
    path = os.path.join(data_path, folder)
    print(f"\n{folder}:")
    print(os.listdir(path))


# In[7]:


import os

raw_path = r"C:\Users\lenovo\Yelp_Business_Intelligence\data\raw"

print(os.listdir(raw_path))


# In[8]:


zip_path = os.path.join(raw_path, "Yelp-JSON.zip")

print("Taille du fichier :", round(os.path.getsize(zip_path) / (1024**3), 2), "GB")


# In[9]:


import zipfile
import os

zip_path = os.path.join(raw_path, "Yelp-JSON.zip")

with zipfile.ZipFile(zip_path, "r") as z:
    for file in z.infolist():
        print(
            file.filename,
            "—",
            round(file.file_size / (1024**3), 2),
            "GB"
        )

    total_size = sum(f.file_size for f in z.infolist())
    print("\nTaille totale après extraction :",
          round(total_size / (1024**3), 2), "GB")


# In[11]:


import zipfile
import tarfile
import os

zip_path = r"C:\Users\lenovo\Yelp_Business_Intelligence\data\raw\Yelp-JSON.zip"

with zipfile.ZipFile(zip_path, "r") as z:
    with z.open("Yelp JSON/yelp_dataset.tar") as tar_file:
        with tarfile.open(fileobj=tar_file, mode="r|*") as tar:

            total_size = 0

            for member in tar:
                if member.isfile():
                    size_gb = member.size / (1024**3)
                    total_size += member.size
                    print(member.name, "—", round(size_gb, 3), "GB")

            print("\nTaille totale après extraction :",
                  round(total_size / (1024**3), 2), "GB")


# In[12]:


import zipfile
import tarfile

zip_path = r"C:\Users\lenovo\Yelp_Business_Intelligence\data\raw\Yelp-JSON.zip"

with zipfile.ZipFile(zip_path, "r") as z:
    with z.open("Yelp JSON/yelp_dataset.tar") as tar_file:
        with tarfile.open(fileobj=tar_file, mode="r|*") as tar:
            for member in tar:
                if member.isfile():
                    print(
                        member.name,
                        round(member.size / (1024**3), 3),
                        "GB"
                    )


# In[13]:


import zipfile
import tarfile

zip_path = r"C:\Users\lenovo\Yelp_Business_Intelligence\data\raw\Yelp-JSON.zip"

with zipfile.ZipFile(zip_path, "r") as z:
    with z.open("Yelp JSON/yelp_dataset.tar") as tar_file:
        with tarfile.open(fileobj=tar_file, mode="r|*") as tar:
            for member in tar:
                if member.isfile():
                    print(
                        member.name,
                        round(member.size / (1024**3), 3),
                        "GB"
                    )


# In[14]:


import shutil

project_path = r"C:\Users\lenovo\Yelp_Business_Intelligence"

total, used, free = shutil.disk_usage(project_path)

print("Espace total :", round(total / (1024**3), 2), "GB")
print("Espace utilisé :", round(used / (1024**3), 2), "GB")
print("Espace libre :", round(free / (1024**3), 2), "GB")


# In[15]:


import zipfile
import tarfile
import os
import shutil

zip_path = r"C:\Users\lenovo\Yelp_Business_Intelligence\data\raw\Yelp-JSON.zip"

raw_path = r"C:\Users\lenovo\Yelp_Business_Intelligence\data\raw"

wanted_files = [
    "yelp_academic_dataset_business.json",
    "yelp_academic_dataset_checkin.json",
    "yelp_academic_dataset_review.json"
]

with zipfile.ZipFile(zip_path, "r") as z:
    with z.open("Yelp JSON/yelp_dataset.tar") as tar_file:
        with tarfile.open(fileobj=tar_file, mode="r|*") as tar:

            for member in tar:
                filename = os.path.basename(member.name)

                if filename in wanted_files:
                    print("Extraction de :", filename)

                    source = tar.extractfile(member)
                    destination = os.path.join(raw_path, filename)

                    with source, open(destination, "wb") as output:
                        shutil.copyfileobj(source, output)

                    print("Terminé :", filename)

print("\nExtraction terminée !")


# In[17]:


import os

for file in wanted_files:
    path = os.path.join(raw_path, file)

    print(
        file,
        "—",
        round(os.path.getsize(path) / (1024**3), 3),
        "GB"
    )


# In[18]:


import os

for file in wanted_files:
    path = os.path.join(raw_path, file)

    size = os.path.getsize(path)

    print(file)
    print("Taille :", round(size / (1024**3), 3), "GB")
    print("Existe :", os.path.exists(path))
    print("-----------------------")


# In[19]:


review_path = os.path.join(
    raw_path,
    "yelp_academic_dataset_review.json"
)

with open(review_path, "r", encoding="utf-8") as f:
    print(f.readline()[:300])


# In[20]:


import os

raw_path = r"C:\Users\lenovo\Yelp_Business_Intelligence\data\raw"

business_path = os.path.join(raw_path, "yelp_academic_dataset_business.json")
checkin_path = os.path.join(raw_path, "yelp_academic_dataset_checkin.json")
review_path = os.path.join(raw_path, "yelp_academic_dataset_review.json")


# In[21]:


business_df = spark.read.json(business_path)

checkin_df = spark.read.json(checkin_path)

print("Business DataFrame créé !")
print("Checkin DataFrame créé !")


# In[22]:


print("BUSINESS")
business_df.printSchema()

print("CHECKIN")
checkin_df.printSchema()


# In[23]:


print("BUSINESS - 5 premières lignes")
business_df.show(5, truncate=False)

print("CHECKIN - 5 premières lignes")
checkin_df.show(5, truncate=False)


# In[24]:


print("Nombre de Business :", business_df.count())
print("Nombre de Checkins :", checkin_df.count())


# In[25]:


review_df = spark.read \
    .option("samplingRatio", 0.01) \
    .json(review_path)

print("Review DataFrame créé !")
review_df.printSchema()


# In[26]:


review_df.select(
    "review_id",
    "business_id",
    "stars",
    "useful",
    "text",
    "date"
).show(5, truncate=50)


# In[27]:


print("BUSINESS STATISTICS")
business_df.select(
    "stars",
    "review_count"
).describe().show()

print("REVIEW STATISTICS")
review_df.select(
    "stars",
    "useful",
    "funny",
    "cool"
).describe().show()


# In[28]:


from pyspark.sql.functions import col, count, when

# Vérifier les valeurs nulles dans Business
business_df.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in business_df.columns
]).show()

# Vérifier les valeurs nulles dans Reviews
review_df.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in review_df.columns
]).show()


# In[29]:


# Vérifier les doublons dans Business
print("Business total:", business_df.count())
print("Business IDs distincts:", business_df.select("business_id").distinct().count())

# Vérifier les doublons dans Reviews
print("Reviews total:", review_df.count())
print("Reviews IDs distincts:", review_df.select("review_id").distinct().count())


# In[30]:


print("Reviews total:", review_df.count())
print("Reviews IDs distincts:", review_df.select("review_id").distinct().count())


# In[31]:


from pyspark.sql.functions import col, count, when

review_df.select(
    count(when(col("useful") == -1, 1)).alias("useful_minus_1"),
    count(when(col("funny") == -1, 1)).alias("funny_minus_1"),
    count(when(col("cool") == -1, 1)).alias("cool_minus_1")
).show()


# In[32]:


review_df.filter(
    (col("useful") == -1) |
    (col("funny") == -1) |
    (col("cool") == -1)
).select(
    "review_id", "useful", "funny", "cool", "stars"
).show(truncate=False)


# In[33]:


from pyspark.sql.functions import when, col

review_clean_df = review_df

for c in ["useful", "funny", "cool"]:
    review_clean_df = review_clean_df.withColumn(
        c,
        when(col(c) == -1, None).otherwise(col(c))
    )

# Vérifier le résultat
review_clean_df.filter(
    (col("useful").isNull()) |
    (col("funny").isNull()) |
    (col("cool").isNull())
).select("review_id", "useful", "funny", "cool").show()


# In[34]:


from pyspark.sql.functions import col

top_businesses = business_df.filter(
    (col("stars") >= 4.5) &
    (col("review_count") >= 100)
)

top_businesses = top_businesses.orderBy(
    col("stars").desc(),
    col("review_count").desc()
)

top_businesses.select(
    "name",
    "city",
    "stars",
    "review_count"
).show(20, truncate=False)


# In[35]:


from pyspark.sql.functions import col, split, explode, trim, avg, count

# Séparer les catégories
category_df = business_df.filter(
    col("categories").isNotNull()
).withColumn(
    "category",
    explode(split(col("categories"), ","))
).withColumn(
    "category",
    trim(col("category"))
)

# Calculer les statistiques par catégorie
category_stats = category_df.groupBy("category").agg(
    count("*").alias("business_count"),
    avg("stars").alias("average_stars")
)

# Garder les catégories avec au moins 100 établissements
category_stats = category_stats.filter(
    col("business_count") >= 100
)

# Trier par note moyenne décroissante
category_stats = category_stats.orderBy(
    col("average_stars").desc()
)

category_stats.show(20, truncate=False)


# In[37]:


from pyspark.sql.functions import col

# Renommer les colonnes pour éviter les conflits
business_selected = business_df.select(
    "business_id",
    "name",
    "city",
    col("stars").alias("business_stars"),
    "review_count"
)

review_selected = review_clean_df.select(
    "business_id",
    "review_id",
    col("stars").alias("review_stars"),
    "text",
    "date",
    "useful",
    "funny",
    "cool"
)

# Effectuer la jointure
business_reviews_df = business_selected.join(
    review_selected,
    on="business_id",
    how="inner"
)

# Afficher les résultats
business_reviews_df.show(10, truncate=50)


# In[38]:


# Créer une vue temporaire SQL
business_df.createOrReplaceTempView("business")

# Exécuter une requête SQL
result = spark.sql("""
    SELECT
        city,
        COUNT(*) AS total_businesses,
        ROUND(AVG(stars), 2) AS average_rating
    FROM business
    GROUP BY city
    HAVING COUNT(*) >= 100
    ORDER BY average_rating DESC
    LIMIT 20
""")

result.show(truncate=False)


# In[39]:


from pyspark.sql.functions import year, col, count, avg, round

# Extraire l'année de chaque avis
reviews_by_year = review_clean_df.withColumn(
    "year",
    year(col("date"))
)

# Calculer les statistiques annuelles
yearly_stats = reviews_by_year.groupBy("year").agg(
    count("*").alias("total_reviews"),
    round(avg("stars"), 2).alias("average_stars")
)

# Trier par année
yearly_stats = yearly_stats.orderBy("year")

yearly_stats.show(30)


# In[40]:


import matplotlib.pyplot as plt

# Convertir le résultat Spark en Pandas
yearly_pd = yearly_stats.toPandas()

# Graphique 1 : nombre d'avis par année
plt.figure(figsize=(10, 5))
plt.plot(
    yearly_pd["year"],
    yearly_pd["total_reviews"],
    marker="o"
)
plt.title("Évolution du nombre d'avis par année")
plt.xlabel("Année")
plt.ylabel("Nombre d'avis")
plt.grid(True)
plt.show()

# Graphique 2 : note moyenne par année
plt.figure(figsize=(10, 5))
plt.plot(
    yearly_pd["year"],
    yearly_pd["average_stars"],
    marker="o"
)
plt.title("Évolution de la note moyenne par année")
plt.xlabel("Année")
plt.ylabel("Note moyenne")
plt.ylim(0, 5)
plt.grid(True)
plt.show()


# In[41]:


from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, col

# Définir une fenêtre par ville
window_spec = Window.partitionBy("city").orderBy(
    col("stars").desc(),
    col("review_count").desc()
)

# Classer les établissements dans chaque ville
ranked_businesses = business_df.withColumn(
    "rank",
    row_number().over(window_spec)
)

# Garder les 3 premiers établissements par ville
top_3_per_city = ranked_businesses.filter(
    col("rank") <= 3
)

top_3_per_city.select(
    "city", "name", "stars", "review_count", "rank"
).show(30, truncate=False)


# In[43]:


import builtins

print("Temps sans cache :", builtins.round(time_without_cache, 3), "secondes")
print("Temps avec cache :", builtins.round(time_with_cache, 3), "secondes")

business_perf_df.unpersist()


# In[44]:


from pyspark.sql.functions import corr

correlation = business_df.select(
    corr("review_count", "stars").alias("correlation")
)

correlation.show()


# In[45]:


from pyspark.sql.functions import when, col, count, avg, round

business_groups = business_df.withColumn(
    "review_group",
    when(col("review_count") <= 10, "01 - 5 à 10 avis")
    .when(col("review_count") <= 50, "02 - 11 à 50 avis")
    .when(col("review_count") <= 100, "03 - 51 à 100 avis")
    .when(col("review_count") <= 500, "04 - 101 à 500 avis")
    .otherwise("05 - Plus de 500 avis")
)

group_analysis = business_groups.groupBy("review_group").agg(
    count("*").alias("total_businesses"),
    round(avg("review_count"), 2).alias("average_reviews"),
    round(avg("stars"), 2).alias("average_stars")
)

group_analysis.orderBy("review_group").show(truncate=False)


# In[46]:


most_reviewed = business_df.orderBy(
    col("review_count").desc()
)

most_reviewed.select(
    "name",
    "city",
    "review_count",
    "stars"
).show(20, truncate=False)


# In[47]:


import matplotlib.pyplot as plt

sample_df = business_df.select(
    "review_count", "stars"
).sample(
    withReplacement=False,
    fraction=0.1,
    seed=42
).toPandas()

plt.figure(figsize=(10, 6))

plt.scatter(
    sample_df["review_count"],
    sample_df["stars"],
    alpha=0.3
)

plt.xscale("log")
plt.xlabel("Nombre d'avis (échelle logarithmique)")
plt.ylabel("Note moyenne")
plt.title("Relation entre le nombre d'avis et la note des établissements")
plt.ylim(0, 5.2)
plt.grid(True)

plt.show()


# In[ ]:





# In[ ]:




