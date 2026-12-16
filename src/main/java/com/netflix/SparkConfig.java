package com.netflix;

import org.apache.spark.sql.SparkSession;

public class SparkConfig {

    public static SparkSession createSparkSession() {

        SparkSession spark = SparkSession.builder()
                .appName("Netflix Data Analysis")
                .master("local[*]")
                .config("spark.sql.shuffle.partitions", "8")
                .config("spark.ui.enabled", "false")
                .config("spark.driver.host", "127.0.0.1")
                .config("spark.driver.bindAddress", "127.0.0.1")
                .getOrCreate();

        spark.sparkContext().setLogLevel("ERROR");

        return spark;
    }
}
