
package com.netflix;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

import static org.apache.spark.sql.functions.*;

public class DataAnalyzer {

    // Analyse 1 : Nombre de films et de series
    public static void analyzeContentCount(Dataset<Row> data) {

        System.out.println(
                "\n===== ANALYSE 1 : FILMS ET SERIES ====="
        );

        Dataset<Row> result = data.groupBy("type")
                .count()
                .withColumnRenamed("count", "total")
                .orderBy(desc("total"));

        result.show(false);

        System.out.println(
                "Nombre total de contenus : " + data.count()
        );
    }

    // Analyse 2 : Proportion des films et des series
    public static void analyzeContentPercentage(Dataset<Row> data) {

        System.out.println(
                "\n===== ANALYSE 2 : PROPORTIONS ====="
        );

        long total = data.count();

        Dataset<Row> result = data.groupBy("type")
                .count()
                .withColumnRenamed("count", "total")
                .withColumn(
                        "percentage",
                        round(
                                col("total")
                                .multiply(100.0)
                                .divide(total),
                                2
                        )
                )
                .orderBy(desc("total"));

        result.show(false);
    }

    // Analyse 3 : Annees de sortie
    public static void analyzeReleaseYears(Dataset<Row> data) {

        System.out.println(
                "\n===== ANALYSE 3 : TOP 10 ANNEES DE SORTIE ====="
        );

        data.filter(col("release_year").isNotNull())
                .groupBy("release_year")
                .count()
                .withColumnRenamed("count", "total")
                .orderBy(desc("total"), desc("release_year"))
                .limit(10)
                .show(false);
    }

    // Analyse 4 : Pays de production
    public static void analyzeTopCountries(Dataset<Row> data) {

        System.out.println(
                "\n===== ANALYSE 4 : TOP 10 PAYS ====="
        );

        Dataset<Row> countries = data.select(
                col("show_id"),
                explode(
                        split(col("country"), ",")
                ).alias("country")
        );

        countries = countries.withColumn(
                "country", trim(col("country"))
        );

        countries = countries.filter(
                col("country").isNotNull()
                .and(col("country").notEqual("Unknown"))
                .and(col("country").notEqual(""))
        );

        countries.dropDuplicates("show_id", "country")
                .groupBy("country")
                .count()
                .withColumnRenamed("count", "total")
                .orderBy(desc("total"), asc("country"))
                .limit(10)
                .show(false);
    }

    // Analyse 5 : Genres
    public static void analyzeTopGenres(Dataset<Row> data) {

        System.out.println(
                "\n===== ANALYSE 5 : TOP 10 GENRES ====="
        );

        Dataset<Row> genres = data.select(
                col("show_id"),
                explode(
                        split(col("listed_in"), ",")
                ).alias("genre")
        );

        genres = genres.withColumn(
                "genre", trim(col("genre"))
        );

        genres = genres.filter(
                col("genre").isNotNull()
                .and(col("genre").notEqual(""))
                .and(col("genre").notEqual("Unknown"))
        );

        genres.dropDuplicates("show_id", "genre")
                .groupBy("genre")
                .count()
                .withColumnRenamed("count", "total")
                .orderBy(desc("total"), asc("genre"))
                .limit(10)
                .show(false);
    }

    // Analyse 6 : Classifications d'age
    public static void analyzeRatings(Dataset<Row> data) {

        System.out.println(
                "\n===== ANALYSE 6 : CLASSIFICATIONS D'AGE ====="
        );

        Dataset<Row> knownRatings = data.filter(
                col("rating").isNotNull()
                .and(col("rating").notEqual("Unknown"))
        );

        long totalKnown = knownRatings.count();

        knownRatings.groupBy("rating")
                .count()
                .withColumnRenamed("count", "total")
                .withColumn(
                        "percentage",
                        round(
                                col("total")
                                .multiply(100.0)
                                .divide(totalKnown),
                                2
                        )
                )
                .orderBy(desc("total"), asc("rating"))
                .show(100, false);

        System.out.println(
                "Classifications connues : " + totalKnown
        );

        System.out.println(
                "Classifications inconnues : "
                + (data.count() - totalKnown)
        );
    }

    // Analyse 7 : Realisateurs
    public static void analyzeTopDirectors(Dataset<Row> data) {

        System.out.println(
                "\n===== ANALYSE 7 : TOP 10 REALISATEURS ====="
        );

        Dataset<Row> directors = data.select(
                col("show_id"),
                explode(
                        split(col("director"), ",")
                ).alias("director")
        );

        directors = directors.withColumn(
                "director", trim(col("director"))
        );

        directors = directors.filter(
                col("director").isNotNull()
                .and(col("director").notEqual("Unknown"))
                .and(col("director").notEqual(""))
        );

        directors.dropDuplicates("show_id", "director")
                .groupBy("director")
                .count()
                .withColumnRenamed("count", "total")
                .orderBy(desc("total"), asc("director"))
                .limit(10)
                .show(false);
    }

    // Analyse 8 : Duree moyenne des films
    public static void analyzeAverageMovieDuration(
            Dataset<Row> data) {

        System.out.println(
                "\n===== ANALYSE 8 : DUREE MOYENNE DES FILMS ====="
        );

        Dataset<Row> movies = data.filter(
                col("type").equalTo("Movie")
                .and(col("duration_minutes").isNotNull())
                .and(col("duration_minutes").gt(0))
        );

        movies.agg(
                count("duration_minutes")
                        .alias("nombre_films"),

                round(avg("duration_minutes"), 2)
                        .alias("duree_moyenne"),

                min("duration_minutes")
                        .alias("duree_min"),

                max("duration_minutes")
                        .alias("duree_max"),

                round(stddev_pop("duration_minutes"), 2)
                        .alias("ecart_type")
        ).show(false);
    }

    // Analyse 9 : Series avec le plus de saisons
    public static void analyzeTopTVShows(Dataset<Row> data) {

        System.out.println(
                "\n===== ANALYSE 9 : TOP 10 SERIES PAR SAISONS ====="
        );

        Dataset<Row> tvShows = data.filter(
                col("type").equalTo("TV Show")
                .and(col("number_of_seasons").isNotNull())
        );

        tvShows.select(
                "title",
                "number_of_seasons",
                "release_year"
        )
        .orderBy(
                desc("number_of_seasons"),
                asc("title")
        )
        .limit(10)
        .show(false);

        System.out.println(
                "\n===== STATISTIQUES DES SERIES ====="
        );

        tvShows.agg(
                count("*").alias("nombre_series"),

                round(avg("number_of_seasons"), 2)
                        .alias("moyenne_saisons"),

                min("number_of_seasons")
                        .alias("minimum"),

                max("number_of_seasons")
                        .alias("maximum")

        ).show(false);
    }

    // Analyse 10 : Evolution annuelle des ajouts
    public static void analyzeYearlyAdditions(Dataset<Row> data) {

        System.out.println(
                "\n===== ANALYSE 10 : EVOLUTION DES AJOUTS ====="
        );

        Dataset<Row> validDates = data.filter(
                col("year_added").isNotNull()
        );

        Dataset<Row> result = validDates
                .groupBy("year_added")
                .agg(

                    sum(
                        when(
                            col("type").equalTo("Movie"), 1
                        ).otherwise(0)
                    ).alias("films"),

                    sum(
                        when(
                            col("type").equalTo("TV Show"), 1
                        ).otherwise(0)
                    ).alias("series"),

                    count("*").alias("total")

                )
                .orderBy(asc("year_added"));

        result.show(100, false);

        System.out.println(
                "Contenus avec date connue : "
                + validDates.count()
        );

        System.out.println(
                "Contenus sans date connue : "
                + (data.count() - validDates.count())
        );
    }
}
