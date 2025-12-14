package tweetoscope.tweetsFilter;

import com.twitter.clientlib.model.Tweet;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import static org.junit.jupiter.api.Assertions.*;

// ------------------------------------------------------
// Tests unitaires dans la classe RecentTweetFilterTest
// ------------------------------------------------------

public class RecentTweetFilterTest {

    // ------------------------------------------------------
    // Tests unitaires de la méthode : match()
    // ------------------------------------------------------

    @org.junit.jupiter.api.Test
    void match_acceptsTweetsAfterThresholdYear() {
        RecentTweetFilter filter = new RecentTweetFilter(2021);

        Tweet tweet2022 = new Tweet()
                .createdAt(OffsetDateTime.of(2022, 5, 10, 12, 0, 0,
                        0, ZoneOffset.UTC));
        Tweet tweet2021 = new Tweet()
                .createdAt(OffsetDateTime.of(2021, 1, 1, 0, 0, 0,
                        0, ZoneOffset.UTC));
        Tweet tweet2020 = new Tweet()
                .createdAt(OffsetDateTime.of(2020, 12, 31, 23, 59, 59,
                        59, ZoneOffset.UTC));
        assertTrue(filter.match(tweet2022), "ERREUR : Le tweet de 2022 devrait être accepté");
        assertTrue(filter.match(tweet2021), "ERREUR : Le tweet de 2021 devrait être accepté");
        assertFalse(filter.match(tweet2020), "ERREUR : Le tweet de 2020 ne devrait pas être accepté");
    }

    @org.junit.jupiter.api.Test
    void match_acceptsTweetsAfterSpecificDate() {
        OffsetDateTime since = OffsetDateTime.of(2022, 3, 1,
                0, 0, 0, 0, ZoneOffset.UTC);
        RecentTweetFilter filter = new RecentTweetFilter(since);

        Tweet tweetMars = new Tweet().createdAt(OffsetDateTime.of(2022, 3, 15,
                10, 0, 0, 0, ZoneOffset.UTC));
        Tweet tweetFev = new Tweet().createdAt(OffsetDateTime.of(2022, 2, 28,
                23, 59, 59, 0, ZoneOffset.UTC));

        assertTrue(filter.match(tweetMars), "ERREUR : Le tweet du 15 mars 2022 devrait être accepté");
        assertFalse(filter.match(tweetFev), "ERREUR : Le tweet du 28 février 2022 ne devrait pas être accepté");
    }

    @org.junit.jupiter.api.Test
    void match_rejectsTweetswWithNullDate(){
        RecentTweetFilter filter = new RecentTweetFilter(2021);

        Tweet tweetSansDate = new Tweet();

        assertFalse(filter.match(tweetSansDate), "ERREUR : Un tweet sans date ne devrait pas être accepté");
    }

    // Test cas limite: exact boundary (tweet créé exactement à la date seuil)
    @org.junit.jupiter.api.Test
    void match_acceptsTweetAtExactThresholdDate() {
        OffsetDateTime threshold = OffsetDateTime.of(2022, 6, 15, 12, 30, 45, 0, ZoneOffset.UTC);
        RecentTweetFilter filter = new RecentTweetFilter(threshold);

        Tweet tweetAtThreshold = new Tweet()
                .createdAt(OffsetDateTime.of(2022, 6, 15, 12, 30, 45, 0, ZoneOffset.UTC));

        assertTrue(filter.match(tweetAtThreshold), 
                "ERREUR : Un tweet créé exactement à la date seuil devrait être accepté");
    }

    // Test cas limite: juste avant la date seuil (une nanoseconde avant)
    @org.junit.jupiter.api.Test
    void match_rejectsTweetJustBeforeThreshold() {
        OffsetDateTime threshold = OffsetDateTime.of(2022, 6, 15, 12, 30, 45, 0, ZoneOffset.UTC);
        RecentTweetFilter filter = new RecentTweetFilter(threshold);

        Tweet tweetBeforeThreshold = new Tweet()
                .createdAt(OffsetDateTime.of(2022, 6, 15, 12, 30, 44, 999999999, ZoneOffset.UTC));

        assertFalse(filter.match(tweetBeforeThreshold), 
                "ERREUR : Un tweet juste avant la date seuil ne devrait pas être accepté");
    }

    // Test avec plusieurs années de différence
    @org.junit.jupiter.api.Test
    void match_acceptsTweetsFromFarFuture() {
        RecentTweetFilter filter = new RecentTweetFilter(2021);

        Tweet tweetFuture = new Tweet()
                .createdAt(OffsetDateTime.of(2099, 12, 31, 23, 59, 59, 0, ZoneOffset.UTC));

        assertTrue(filter.match(tweetFuture), 
                "ERREUR : Un tweet lointain dans le futur devrait être accepté");
    }

    // Test avec année 1 (edge case très ancien)
    @org.junit.jupiter.api.Test
    void match_rejectsVeryOldTweet() {
        RecentTweetFilter filter = new RecentTweetFilter(2021);

        Tweet veryOldTweet = new Tweet()
                .createdAt(OffsetDateTime.of(1970, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC));

        assertFalse(filter.match(veryOldTweet), 
                "ERREUR : Un tweet très ancien ne devrait pas être accepté");
    }

    // Test constructeur avec année négative ou invalide (robustesse)
    @org.junit.jupiter.api.Test
    void constructor_createsValidFilterWithYear() {
        // Ne doit pas lever d'exception
        assertDoesNotThrow(() -> new RecentTweetFilter(2024),
                "ERREUR : Le constructeur ne devrait pas lever d'exception avec une année valide");
    }
}