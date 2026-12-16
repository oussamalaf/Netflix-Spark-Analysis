
package com.netflix;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;

import static org.apache.spark.sql.functions.*;

public class AdvancedAnalyzer {

    // Methode reutilisable : separation des valeurs multiples
    private static Dataset<Row> createRelations(
            Dataset<Row> data,
            String sourceColumn,
            String targetColumn) {

        Dataset<Row> relations = data.select(
                col("show_id"),
                explode(
                    split(col(sourceColumn), ",")
                ).alias(targetColumn)
        );

        relations = relations.withColumn(
                targetColumn,
                trim(col(targetColumn))
        );

        return relations.filter(
                col(targetColumn).isNotNull()
                .and(col(targetColumn).notEqual(""))
                .and(col(targetColumn).notEqual("Unknown"))
        ).dropDuplicates("show_id", targetColumn);
    }

    // Analyse avancee 1 : Jointure contenus et genres
    public static void analyzeContentGenres(Dataset<Row> data) {

        System.out.println(
            "\n===== ANALYSE AVANCEE 1 : JOINTURE CONTENUS ET GENRES ====="
        );

        Dataset<Row> contents = data.select(
                "show_id",
                "title",
                "type",
                "release_year",
                "duration_minutes",
                "number_of_seasons"
        );

        Dataset<Row> genres = createRelations(
                data, "listed_in", "genre"
        );

        Dataset<Row> joinedData = contents.join(
                genres, "show_id", "inner"
        );

        System.out.println(
                "Nombre de contenus : " + contents.count()
        );

        System.out.println(
                "Nombre de relations contenu-genre : "
                + genres.count()
        );

        System.out.println(
                "Nombre de lignes apres jointure : "
                + joinedData.count()
        );

        System.out.println(
                "Nombre de contenus distincts apres jointure : "
                + joinedData.select("show_id")
                .distinct().count()
        );

        System.out.println("\n===== APERCU DE LA JOINTURE =====");

        joinedData.select(
                "show_id", "title", "type", "genre"
        ).show(20, false);

        System.out.println(
                "\n===== GENRES PAR TYPE DE CONTENU ====="
        );

        joinedData.groupBy("type", "genre")
                .agg(
                    countDistinct("show_id").alias("total")
                )
                .orderBy(desc("total"), asc("genre"))
                .show(20, false);

        System.out.println(
                "\nJointure et aggregation terminees !"
        );
    }

    // Analyse avancee 2 : Jointure contenus et pays
    public static void analyzeContentCountries(Dataset<Row> data) {

        System.out.println(
            "\n===== ANALYSE AVANCEE 2 : JOINTURE CONTENUS ET PAYS ====="
        );

        Dataset<Row> contents = data.select(
                "show_id",
                "title",
                "type",
                "release_year"
        );

        Dataset<Row> countries = createRelations(
                data, "country", "country"
        );

        Dataset<Row> joinedData = contents.join(
                countries, "show_id", "inner"
        );

        long totalContents = contents.count();

        long distinctContents = joinedData
                .select("show_id")
                .distinct()
                .count();

        System.out.println(
                "Nombre de contenus : " + totalContents
        );

        System.out.println(
                "Relations contenu-pays : " + countries.count()
        );

        System.out.println(
                "Lignes apres jointure : " + joinedData.count()
        );

        System.out.println(
                "Contenus avec pays connu : " + distinctContents
        );

        System.out.println(
                "Contenus sans pays connu : "
                + (totalContents - distinctContents)
        );

        System.out.println(
                "\n===== APERCU JOINTURE CONTENUS-PAYS ====="
        );

        joinedData.select(
                "show_id", "title", "type", "country"
        ).show(20, false);

        System.out.println(
                "\n===== TOP 10 PAYS : FILMS ET SERIES ====="
        );

        joinedData.groupBy("country")
                .agg(

                    countDistinct(
                        when(
                            col("type").equalTo("Movie"),
                            col("show_id")
                        )
                    ).alias("films"),

                    countDistinct(
                        when(
                            col("type").equalTo("TV Show"),
                            col("show_id")
                        )
                    ).alias("series"),

                    countDistinct("show_id").alias("total")
                )
                .orderBy(desc("total"), asc("country"))
                .limit(10)
                .show(false);

        System.out.println("\nDeuxieme jointure terminee !");
    }

    // Analyse avancee 3 : Window Functions
    public static void analyzeGenreRanking(Dataset<Row> data) {

        System.out.println(
            "\n===== ANALYSE AVANCEE 3 : WINDOW FUNCTIONS ====="
        );

        Dataset<Row> contents = data.select(
                "show_id", "type"
        );

        Dataset<Row> genres = createRelations(
                data, "listed_in", "genre"
        );

        Dataset<Row> joinedData = contents.join(
                genres, "show_id", "inner"
        );

        // Calcul du nombre de contenus par type et genre
        Dataset<Row> genreStats = joinedData
                .groupBy("type", "genre")
                .agg(
                    countDistinct("show_id").alias("total")
                );

        // Definition de la fenetre de classement
        WindowSpec rankingWindow = Window
                .partitionBy("type")
                .orderBy(desc("total"), asc("genre"));

        // Classement independant pour chaque type
        Dataset<Row> rankedGenres = genreStats.withColumn(
                "rang",
                row_number().over(rankingWindow)
        );

        // Top 5 des genres pour chaque type
        Dataset<Row> topGenres = rankedGenres
                .filter(col("rang").leq(5))
                .select("type", "rang", "genre", "total")
                .orderBy(asc("type"), asc("rang"));

        System.out.println(
                "\n===== TOP 5 GENRES PAR TYPE ====="
        );

        topGenres.show(20, false);

        System.out.println(
                "Nombre de lignes du classement : "
                + topGenres.count()
        );

        System.out.println(
                "\nAnalyse Window Functions terminee !"
        );
        
    }
    
    // Analyse avancee 4 : Evolution mensuelle
    public static void analyzeMonthlyAdditions(Dataset<Row> data) {

        System.out.println(
            "\n===== ANALYSE AVANCEE 4 : EVOLUTION MENSUELLE ====="
        );

        // Conserver uniquement les dates connues
        Dataset<Row> validDates = data.filter(
                col("date_added").isNotNull()
        );

        // Creation de la colonne annee-mois
        Dataset<Row> monthlyData = validDates.withColumn(
                "year_month",
                date_format(col("date_added"), "yyyy-MM")
        );

        // Nombre de films et de series par mois
        Dataset<Row> monthlyStats = monthlyData
                .groupBy("year_month")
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
                .orderBy(asc("year_month"));

        // Fenetre pour le calcul du cumul
        WindowSpec cumulativeWindow = Window
                .orderBy(asc("year_month"))
                .rowsBetween(
                    Window.unboundedPreceding(),
                    Window.currentRow()
                );

        Dataset<Row> cumulativeStats = monthlyStats
                .withColumn(
                    "total_cumule",
                    sum("total").over(cumulativeWindow)
                )
                .orderBy(asc("year_month"));

        System.out.println(
                "\n===== EVOLUTION MENSUELLE CUMULEE ====="
        );

        cumulativeStats.show(200, false);

        // Top 10 des mois avec le plus d'ajouts
        System.out.println(
                "\n===== TOP 10 MOIS AVEC LE PLUS D'AJOUTS ====="
        );

        monthlyStats.orderBy(
                desc("total"),
                asc("year_month")
        )
        .limit(10)
        .show(false);

        // Repartition par mois du calendrier
        System.out.println(
                "\n===== REPARTITION PAR MOIS DU CALENDRIER ====="
        );

        validDates
                .withColumn(
                    "mois",
                    month(col("date_added"))
                )
                .groupBy("mois")
                .count()
                .withColumnRenamed("count", "total")
                .orderBy(asc("mois"))
                .show(12, false);

        // Verification du total
        System.out.println(
                "Contenus avec date connue : "
                + validDates.count()
        );

        cumulativeStats.agg(
                max("total_cumule").alias("cumul_final")
        ).show(false);

        System.out.println(
                "\nAnalyse mensuelle terminee !"
        );
    }

}
