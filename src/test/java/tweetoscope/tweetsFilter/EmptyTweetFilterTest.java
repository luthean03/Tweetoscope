package tweetoscope.tweetsFilter;

import com.twitter.clientlib.model.Tweet;
import static org.junit.jupiter.api.Assertions.*;

// ------------------------------------------------------
// Test unitaire dans la classe EmptyTweetFilter
// ------------------------------------------------------

public class EmptyTweetFilterTest {

    // ------------------------------------------------------
    // Test unitaire de la méthode : match()
    // ------------------------------------------------------

    @org.junit.jupiter.api.Test
    void match_alwaysReturnsTrue() {
        EmptyTweetFilter filter = new EmptyTweetFilter();

        Tweet tweet1 = new Tweet().lang("en").text("Hello");
        Tweet tweet2 = new Tweet().lang("fr").text("Salut");
        Tweet tweet3 = new Tweet(); // même vide

        assertTrue(filter.match(tweet1));
        assertTrue(filter.match(tweet2));
        assertTrue(filter.match(tweet3));
    }

    // Test: même avec tous les champs null
    @org.junit.jupiter.api.Test
    void match_acceptsTweetWithAllNullFields() {
        EmptyTweetFilter filter = new EmptyTweetFilter();
        Tweet emptyTweet = new Tweet();
        
        assertTrue(filter.match(emptyTweet), 
                "ERREUR: EmptyTweetFilter doit accepter un tweet même si tous les champs sont null");
    }

    // Test: vérifier cohérence (même instance, appels multiples)
    @org.junit.jupiter.api.Test
    void match_consistentResultsAcrossMultipleCalls() {
        EmptyTweetFilter filter = new EmptyTweetFilter();
        Tweet tweet = new Tweet().lang("de").text("Guten Tag");
        
        assertTrue(filter.match(tweet), "Premier appel");
        assertTrue(filter.match(tweet), "Deuxième appel");
        assertTrue(filter.match(tweet), "Troisième appel");
    }

    // Test: plusieurs instances produisent le même résultat
    @org.junit.jupiter.api.Test
    void match_multipleInstancesConsistency() {
        EmptyTweetFilter filter1 = new EmptyTweetFilter();
        EmptyTweetFilter filter2 = new EmptyTweetFilter();
        Tweet tweet = new Tweet().text("Test");
        
        assertTrue(filter1.match(tweet), "Instance 1");
        assertTrue(filter2.match(tweet), "Instance 2");
        assertEquals(filter1.match(tweet), filter2.match(tweet), 
                "ERREUR: Deux instances d'EmptyTweetFilter doivent se comporter de la même façon");
    }

    // Test: vérifier qu'aucune exception n'est levée
    @org.junit.jupiter.api.Test
    void match_neverThrowsException() {
        EmptyTweetFilter filter = new EmptyTweetFilter();
        Tweet tweet = new Tweet();
        
        assertDoesNotThrow(() -> filter.match(tweet),
                "ERREUR: match() ne doit jamais lever d'exception");
    }

    // Test: avec tweet contenant des caractères spéciaux
    @org.junit.jupiter.api.Test
    void match_acceptsTweetWithSpecialCharacters() {
        EmptyTweetFilter filter = new EmptyTweetFilter();
        Tweet specialTweet = new Tweet()
                .text("Test 🚀 #hashtag @mention émojis accentés");
        
        assertTrue(filter.match(specialTweet),
                "ERREUR: EmptyTweetFilter doit accepter les tweets avec caractères spéciaux");
    }

    // Test: avec tweet très long
    @org.junit.jupiter.api.Test
    void match_acceptsTweetWithLongText() {
        EmptyTweetFilter filter = new EmptyTweetFilter();
        String longText = "a".repeat(10000); // 10k caractères
        Tweet longTweet = new Tweet().text(longText);
        
        assertTrue(filter.match(longTweet),
                "ERREUR: EmptyTweetFilter doit accepter les tweets très longs");
    }
}