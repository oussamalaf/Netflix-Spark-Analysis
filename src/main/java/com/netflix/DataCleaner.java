
package com.netflix;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;

import static org.apache.spark.sql.functions.*;

public class DataCleaner {

    // 1. Detection des valeurs manquantes
    public static void analyzeMissingValues(Dataset<Row> data) {

        System.out.println("\n===== VALEURS MANQUANTES =====");

        String[] columns = data.columns();
        Column[] expressions = new Column[columns.length];

        for (int i = 0; i < columns.length; i++) {

            expressions[i] = count(
                    when(
                            col(columns[i]).isNull()
                            .or(trim(col(columns[i])
                            .cast("string")).equalTo("")),
                            1
                    )
            ).alias(columns[i]);
        }

        data.select(expressions).show(false);
    }

    // 2. Suppression des doublons
    public static Dataset<Row> removeDuplicates(Dataset<Row> data) {

        System.out.println("\n===== DETECTION DES DOUBLONS =====");

        long countBefore = data.count();

        Dataset<Row> uniqueData = data.dropDuplicates();

        long countAfter = uniqueData.count();

        System.out.println("Lignes avant : " + countBefore);
        System.out.println("Lignes apres : " + countAfter);
        System.out.println("Doublons supprimes : "
                + (countBefore - countAfter));

        System.out.println("\n===== IDENTIFIANTS REPETES =====");

        uniqueData.groupBy("show_id")
                .count()
                .filter(col("count").gt(1))
                .show(false);

        return uniqueData;
    }

    // 3. Nettoyage des chaines
    public static Dataset<Row> cleanStrings(Dataset<Row> data) {

        System.out.println("\n===== NETTOYAGE DES CHAINES =====");

        for (StructField field : data.schema().fields()) {

            if (field.dataType().equals(DataTypes.StringType)) {

                String columnName = field.name();

                data = data.withColumn(
                        columnName,
                        when(
                                trim(col(columnName)).equalTo(""),
                                lit(null).cast("string")
                        ).otherwise(trim(col(columnName)))
                );
            }
        }

        return data;
    }

    // 4. Traitement des valeurs manquantes
    public static Dataset<Row> handleMissingValues(
            Dataset<Row> data) {

        System.out.println("\n===== TRAITEMENT DES VALEURS MANQUANTES =====");

        return data.na().fill(
                "Unknown",
                new String[]{"director", "cast", "country"}
        );
    }

    // 5. Detection des anomalies
    public static void detectRatingDurationAnomalies(
            Dataset<Row> data) {

        System.out.println("\n===== ANOMALIES RATING ET DURATION =====");

        data.filter(
                col("duration").isNull()
                .or(col("rating").isNull())
                .or(col("rating").rlike("^[0-9]+ min$"))
                .or(col("rating").rlike("^[0-9]+ Seasons?$"))
        )
        .select("show_id", "title", "type", "rating", "duration")
        .show(false);
    }

    // 6. Correction des anomalies
    public static Dataset<Row> fixRatingDurationAnomalies(
            Dataset<Row> data) {

        System.out.println("\n===== CORRECTION DES ANOMALIES =====");

        Column anomaly = col("duration").isNull()
                .and(
                    col("type").equalTo("Movie")
                    .and(col("rating").rlike("^[0-9]+ min$"))
                    .or(
                        col("type").equalTo("TV Show")
                        .and(col("rating").rlike("^[0-9]+ Seasons?$"))
                    )
                );

        data = data.withColumn("_anomaly", anomaly);

        long correctedCount = data.filter(col("_anomaly")).count();

        data = data.withColumn(
                "duration",
                when(col("_anomaly"), col("rating"))
                .otherwise(col("duration"))
        );

        data = data.withColumn(
                "rating",
                when(col("_anomaly"), lit("Unknown"))
                .otherwise(col("rating"))
        );

        data = data.drop("_anomaly");

        data = data.na().fill(
                "Unknown",
                new String[]{"rating"}
        );

        System.out.println("Durees recuperees : " + correctedCount);

        System.out.println("Classifications inconnues : "
                + data.filter(col("rating")
                .equalTo("Unknown")).count());

        return data;
    }

    // 7. Conversion des dates
    public static Dataset<Row> convertDates(Dataset<Row> data) {

        System.out.println("\n===== CONVERSION DES DATES =====");

        long missingBefore =
                data.filter(col("date_added").isNull()).count();

        data.sparkSession().conf().set(
                "spark.sql.legacy.timeParserPolicy", "CORRECTED"
        );

        data = data.withColumn(
                "date_added",
                coalesce(
                    try_to_timestamp(
                        col("date_added").cast("string"),
                        lit("MMMM d, yyyy")
                    ),
                    try_to_timestamp(
                        col("date_added").cast("string"),
                        lit("yyyy-MM-dd")
                    )
                ).cast("date")
        );

        data = data.withColumn(
                "year_added", year(col("date_added"))
        );

        data = data.withColumn(
                "month_added", month(col("date_added"))
        );

        long missingAfter =
                data.filter(col("date_added").isNull()).count();

        System.out.println("Dates manquantes avant : " + missingBefore);
        System.out.println("Dates manquantes apres : " + missingAfter);
        System.out.println("Echecs de conversion : "
                + (missingAfter - missingBefore));

        return data;
    }

    // 8. Validation des annees de sortie
    public static Dataset<Row> validateReleaseYears(
            Dataset<Row> data) {

        System.out.println("\n===== VALIDATION DES ANNEES =====");

        data = data.withColumn(
                "release_year",
                expr("try_cast(release_year AS INT)")
        );

        Column validYear = col("release_year")
                .geq(1888)
                .and(col("release_year")
                .leq(year(current_date())));

        long invalidYears = data.filter(
                col("release_year").isNull()
                .or(not(validYear))
        ).count();

        data = data.withColumn(
                "release_year",
                when(validYear, col("release_year"))
                .otherwise(lit(null).cast("int"))
        );

        System.out.println("Annees invalides ou manquantes : "
                + invalidYears);

        data.select(
                min("release_year").alias("annee_min"),
                max("release_year").alias("annee_max")
        ).show(false);

        return data;
    }

    // 9. Extraction des durees et des saisons
    public static Dataset<Row> extractDurations(
            Dataset<Row> data) {

        System.out.println("\n===== EXTRACTION DES DUREES =====");

        // Duree des films en minutes
        data = data.withColumn(
                "duration_minutes",
                when(
                    col("type").equalTo("Movie")
                    .and(col("duration")
                    .rlike("^[1-9][0-9]* min$")),
                    regexp_extract(
                        col("duration"), "([0-9]+)", 1
                    ).cast("int")
                ).otherwise(lit(null).cast("int"))
        );

        // Nombre de saisons des series
        data = data.withColumn(
                "number_of_seasons",
                when(
                    col("type").equalTo("TV Show")
                    .and(col("duration")
                    .rlike("^[1-9][0-9]* Seasons?$")),
                    regexp_extract(
                        col("duration"), "([0-9]+)", 1
                    ).cast("int")
                ).otherwise(lit(null).cast("int"))
        );

        long movieCount = data.filter(
                col("type").equalTo("Movie")
        ).count();

        long tvShowCount = data.filter(
                col("type").equalTo("TV Show")
        ).count();

        long validMovies = data.filter(
                col("type").equalTo("Movie")
                .and(col("duration_minutes").isNotNull())
        ).count();

        long validTvShows = data.filter(
                col("type").equalTo("TV Show")
                .and(col("number_of_seasons").isNotNull())
        ).count();

        System.out.println("Nombre de films : " + movieCount);
        System.out.println("Durees films valides : " + validMovies);

        System.out.println("Nombre de series : " + tvShowCount);
        System.out.println("Saisons valides : " + validTvShows);

        System.out.println("Durees films invalides : "
                + (movieCount - validMovies));

        System.out.println("Saisons invalides : "
                + (tvShowCount - validTvShows));

        data.select(
                "title",
                "type",
                "duration",
                "duration_minutes",
                "number_of_seasons"
        ).show(20, false);

        return data;
    }
}
