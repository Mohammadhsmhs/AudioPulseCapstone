import pandas as pd
import matplotlib.pyplot as plt
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, desc

# Configuration
CSV_FILE = "combined_metadata.csv"
CHART_FILE = "tag_count_analysis.png"


def load_data():
    """
    Load data for analysis using both Pandas and Spark.
    
    Returns:
        tuple: (pandas_df, spark_df, spark_session)
    """
    try:
        # Load with Pandas
        df = pd.read_csv(CSV_FILE)
        print(f"✅ Loaded data with Pandas: {df.shape[0]} rows, {df.shape[1]} columns")
        
        # Load with Spark
        spark = SparkSession.builder.appName("AudioAnalysis").getOrCreate()
        sdf = spark.read.csv(CSV_FILE, header=True, inferSchema=True)
        print(f"✅ Loaded data with Spark: {sdf.count()} rows")
        
        return df, sdf, spark
        
    except FileNotFoundError:
        raise FileNotFoundError(f"CSV file not found: {CSV_FILE}")
    except Exception as e:
        raise Exception(f"Error loading data: {e}")


def run_descriptive_statistics(df, sdf):
    """
    Run descriptive statistics analysis using both Pandas and Spark.
    
    Args:
        df: Pandas DataFrame
        sdf: Spark DataFrame
    """
    print("=== 3.1 Descriptive Statistics ===\n")
    
    # 1. Average duration
    avg_duration = df["duration_seconds"].mean()
    print("1. Average duration (seconds):")
    print(f"   Pandas: {avg_duration:.2f}")
    print("   Spark:")
    sdf.select(avg("duration_seconds")).show()
    print()
    
    # 2. Most frequent uploader
    most_freq_uploader = df["uploader"].value_counts().idxmax()
    print("2. Most frequent uploader:")
    print(f"   Pandas: {most_freq_uploader}")
    print("   Spark:")
    sdf.groupBy("uploader").count().orderBy(desc("count")).show(1)
    print()
    
    # 3. Top 5 videos by views
    top5_views = df[["title", "view_count"]].sort_values(by="view_count", ascending=False).head(5)
    print("3. Top 5 videos by views:")
    print("   Pandas:")
    print(top5_views.to_string(index=False))
    print("   Spark:")
    sdf.select("title", "view_count").orderBy(desc("view_count")).show(5)
    print()
    
    # 4. Average likes per year
    avg_likes_per_year = df.groupby("year_uploaded")["like_count"].mean()
    print("4. Average likes per year:")
    print("   Pandas:")
    print(avg_likes_per_year.to_string())
    print("   Spark:")
    sdf.groupBy("year_uploaded").agg(avg("like_count").alias("avg_likes")).orderBy("year_uploaded").show()
    print()
    
    # 5. Videos missing artist info
    missing_artist = df["artist"].isnull().sum()
    print("5. Videos missing artist information:")
    print(f"   Pandas: {missing_artist}")
    print("   Spark:")
    print(sdf.filter(col("artist").isNull()).count())
    print()


def run_tag_content_analysis(df, sdf):
    """
    Run tag and content characteristics analysis.
    
    Args:
        df: Pandas DataFrame
        sdf: Spark DataFrame
    """
    print("=== 3.2 Tag and Content Characteristics ===\n")
    
    # 1. Tag count visualization
    print("1. Tag count per video (visualization):")
    plt.figure(figsize=(12, 8))
    bars = plt.bar(range(len(df)), df["tag_count"])
    plt.title("Number of Tags per Video")
    plt.xlabel("Videos")
    plt.ylabel("Number of Tags")
    
    # Limit title length for better readability
    short_titles = []
    for title in df["title"]:
        if len(title) > 30:
            short_titles.append(title[:27] + "...")
        else:
            short_titles.append(title)
    
    plt.xticks(range(len(df)), short_titles, rotation=45, ha='right')
    plt.tight_layout()
    plt.show()
    print()
    
    # 2. Total views per uploader
    views_per_uploader = df.groupby("uploader")["view_count"].sum().sort_values(ascending=False)
    print("2. Total views per uploader:")
    print("   Pandas:")
    print(views_per_uploader.to_string())
    print("   Spark:")
    sdf.groupBy("uploader").agg({"view_count": "sum"}).orderBy(desc("sum(view_count)"), "uploader").show()
    print()
    
    # 3. Longest video
    longest_video = df.loc[df["duration_seconds"].idxmax()]
    print("3. Video with longest duration:")
    print(f"   Pandas: {longest_video['title']} ({longest_video['duration_seconds']} seconds)")
    print("   Spark:")
    sdf.orderBy(desc("duration_seconds")).select("title", "duration_seconds").show(1)
    print()
    
    # 4. Videos per year
    videos_per_year = df["year_uploaded"].value_counts().sort_index()
    print("4. Number of videos uploaded each year:")
    print("   Pandas:")
    print(videos_per_year.to_string())
    print("   Spark:")
    sdf.groupBy("year_uploaded").count().orderBy("year_uploaded").show()
    print()
    
    # 5. Correlation between views and likes
    corr = df[["view_count", "like_count"]].dropna()
    corr = corr[(corr["view_count"] > 0) & (corr["like_count"] > 0)]
    if corr.shape[0] > 0:
        correlation = pd.Series(corr["view_count"]).corr(pd.Series(corr["like_count"]))
    else:
        correlation = None
    
    print("5. Correlation between views and likes:")
    print(f"   Pandas: {correlation}")
    print("   Spark:")
    sdf2 = sdf.withColumn("view_count", col("view_count").cast("double")).withColumn("like_count", col("like_count").cast("double"))
    print(sdf2.stat.corr("view_count", "like_count"))
    print()


def run_derived_metrics(df, sdf):
    """
    Run derived metrics and custom analysis.
    
    Args:
        df: Pandas DataFrame
        sdf: Spark DataFrame
    """
    print("=== 3.3 Derived Metrics & Custom Analysis ===\n")
    
    # 1. Highest likes per second
    df["likes_per_second"] = df["like_count"] / df["duration_seconds"]
    likes_per_second_valid = df["likes_per_second"].notna() & (df["likes_per_second"] > 0)
    
    print("1. Video with highest likes per second:")
    if likes_per_second_valid.any():
        best_likes_per_sec = df.loc[likes_per_second_valid, :].loc[df["likes_per_second"].idxmax()]
        print(f"   Pandas: {best_likes_per_sec['title']}")
    else:
        print("   Pandas: No valid data for likes per second")
    
    print("   Spark:")
    sdf3 = sdf.withColumn("likes_per_second", col("like_count") / col("duration_seconds"))
    sdf3.orderBy(desc("likes_per_second")).select("title", "likes_per_second").show(1)
    print()
    
    # 2. Uploader with longest total duration
    total_duration_per_uploader = df.groupby("uploader")["duration_seconds"].sum().sort_values(ascending=False)
    print("2. Uploader with longest total duration:")
    print(f"   Pandas: {total_duration_per_uploader.idxmax()}")
    print("   Spark:")
    sdf.groupBy("uploader").agg({"duration_seconds": "sum"}).orderBy(desc("sum(duration_seconds)"), "uploader").show(1)
    print()
    
    # 3. Views to likes ratio
    df["views_to_likes"] = df["view_count"] / df["like_count"]
    print("3. Views to likes ratio (first 5):")
    print("   Pandas:")
    print(df[["title", "views_to_likes"]].head().to_string(index=False))
    print("   Spark:")
    sdf4 = sdf.withColumn("views_to_likes", col("view_count") / col("like_count"))
    sdf4.select("title", "views_to_likes").show(5)
    print()


def run_analysis():
    """
    Run the complete data analysis pipeline.
    """
    print("=== AudioPulse Data Analysis Pipeline ===\n")
    
    try:
        # Load data
        print("Loading data...")
        df, sdf, spark = load_data()
        print()
        
        # Run all analyses
        run_descriptive_statistics(df, sdf)
        run_tag_content_analysis(df, sdf)
        run_derived_metrics(df, sdf)
        
        # Cleanup
        spark.stop()
        print("✅ Analysis completed successfully!")
        
    except Exception as e:
        print(f"❌ Analysis failed: {e}")
        return None


if __name__ == "__main__":
    run_analysis()
