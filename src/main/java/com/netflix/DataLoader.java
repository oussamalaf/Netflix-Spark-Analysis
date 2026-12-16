
package com.netflix;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

public class DataLoader {

    public static Dataset<Row> loadData(
            SparkSession spark, String filePath) {

        System.out.println("\n===== CHARGEMENT DES DONNEES =====");

        Dataset<Row> data = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .option("multiLine", "true")
                .option("quote", "\"")
                .option("escape", "\"")
                .option("mode", "FAILFAST")
                .option("encoding", "UTF-8")
                .csv(filePath);

        System.out.println("Dataset charge avec succes !");
        System.out.println("Nombre de lignes : " + data.count());
        System.out.println("Nombre de colonnes : " + data.columns().length);

        return data;
    }

    public static void displayData(Dataset<Row> data) {

        System.out.println("\n===== APERCU DES DONNEES =====");
        data.show(20, true);

        System.out.println("\n===== SCHEMA DU DATASET =====");
        data.printSchema();
    }
}
