package tweetoscope.tweetsFilter;

import com.twitter.clientlib.model.Tweet;
import java.util.ArrayList;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

// ------------------------------------------------------
// Tests unitaires dans la classe TweetFilterTest
// ------------------------------------------------------

class TweetFilterTest {

    // ------------------------------------------------------
    // Tests unitaires de la méthode : applyFilterChain()
    // ------------------------------------------------------

    private TweetFilter tweetFilter;

    // Méthode teste que les tweets anglais sont acceptés par le filtre
    @org.junit.jupiter.api.Test
    void testApplyFilterChain_acceptsEnglishTweet(){
        List<TweetFilter.FilterCondition> filters = new ArrayList<>();
        filters.add(tweet -> "en".equals(tweet.getLang())); //Ajout d'un filtre anglais
        tweetFilter = new TweetFilter(filters);

        Tweet tweet = new Tweet()
                .lang("en")
                .text("Hello guys")
                .id("111");

        boolean result;
        try {
            // La méthode applyFilterChain est privé on utilse getDeclaredMethod() pour la récupérée
            // <Classe de la méthode>.class.getDeclaredMethod("<Nom méthode>, Type de paramètre que prend la méthode)
            var method = TweetFilter.class.getDeclaredMethod("applyFilterChain", Tweet.class);
            method.setAccessible(true); //permet d'appeler la méthode privée

            //exécute la méthode avec notre paramètre tweet
            result = (boolean) method.invoke(tweetFilter, tweet); //On doit forcer le cast car metho.invoke renvoie un Objet
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        assertTrue(result, "ERREUR : Le Tweet en anglais devrait être accepté par le filtre");
    }

    @org.junit.jupiter.api.Test
    void testApplyFilterChain_rejectFrenchTweet(){
        List<TweetFilter.FilterCondition> filters = new ArrayList<>();
        filters.add(tweet -> "en".equals(tweet.getLang())); //Ajout d'un filtre anglais
        tweetFilter = new TweetFilter(filters);

        Tweet tweet = new Tweet()
                .lang("fr")
                .text("Salut tout le monde")
                .id("112");

        boolean result;
        try {
            var method = TweetFilter.class.getDeclaredMethod("applyFilterChain", Tweet.class);
            method.setAccessible(true);

            result = (boolean) method.invoke(tweetFilter, tweet);
        } catch(Exception e) {
            throw new RuntimeException(e);
        }
        assertFalse(result, "ERREUR : Le tweet en français ne devrait pas être accepté par le filtre");
    }

    @org.junit.jupiter.api.Test
    void testApplyFilterChain_withNoFilters_returnsTrue() {
        List<TweetFilter.FilterCondition> filters = new ArrayList<>();
        tweetFilter = new TweetFilter(filters);
        Tweet tweet = new Tweet().lang("en").text("Test");
        boolean result;
        try {
            var method = TweetFilter.class.getDeclaredMethod("applyFilterChain", Tweet.class);
            method.setAccessible(true);
            result = (boolean) method.invoke(tweetFilter, tweet);
        } catch(Exception e) {
            throw new RuntimeException(e);
        }
        assertTrue(result, "Sans filtres, tous les tweets doivent être acceptés");
    }

    // ------------------------------------------------------
    // Test unitaire de la méthode : stop()
    // ------------------------------------------------------

    @org.junit.jupiter.api.Test
    void testStop_PutRunningToFalse(){
        List<TweetFilter.FilterCondition> filters = new ArrayList<>();
        tweetFilter = new TweetFilter(filters);
        boolean result;
        try {
            var field = TweetFilter.class.getDeclaredField("running");
            field.setAccessible(true);
            tweetFilter.stop();

            result = (boolean) field.get(tweetFilter);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        assertFalse(result, "ERREUR : La méthode stop() doit mettre running à false");
    }

    // Test: Multiple filters in chain (AND logic)
    @org.junit.jupiter.api.Test
    void testApplyFilterChain_multipleFiltersAllMustPass() {
        List<TweetFilter.FilterCondition> filters = new ArrayList<>();
        filters.add(tweet -> "en".equals(tweet.getLang())); // Filter 1: English only
        filters.add(tweet -> tweet.getText() != null && tweet.getText().contains("test")); // Filter 2: Contains "test"
        
        tweetFilter = new TweetFilter(filters);

        Tweet tweetEnglishWithTest = new Tweet()
                .lang("en")
                .text("This is a test message")
                .id("201");

        boolean result;
        try {
            var method = TweetFilter.class.getDeclaredMethod("applyFilterChain", Tweet.class);
            method.setAccessible(true);
            result = (boolean) method.invoke(tweetFilter, tweetEnglishWithTest);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        assertTrue(result, "ERREUR : Tweet qui passe tous les filtres doit être accepté");
    }

    // Test: Multiple filters where one fails
    @org.junit.jupiter.api.Test
    void testApplyFilterChain_oneFilterFailsRejectsAll() {
        List<TweetFilter.FilterCondition> filters = new ArrayList<>();
        filters.add(tweet -> "en".equals(tweet.getLang())); 
        filters.add(tweet -> tweet.getText() != null && tweet.getText().contains("test")); 
        
        tweetFilter = new TweetFilter(filters);

        Tweet tweetEnglishButNoTest = new Tweet()
                .lang("en")
                .text("This is a message without the keyword")
                .id("202");

        boolean result;
        try {
            var method = TweetFilter.class.getDeclaredMethod("applyFilterChain", Tweet.class);
            method.setAccessible(true);
            result = (boolean) method.invoke(tweetFilter, tweetEnglishButNoTest);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        assertFalse(result, "ERREUR : Si un filtre échoue, le tweet doit être rejeté (AND logic)");
    }

    // Test: Empty tweet (null text)
    @org.junit.jupiter.api.Test
    void testApplyFilterChain_nullTweetText() {
        List<TweetFilter.FilterCondition> filters = new ArrayList<>();
        filters.add(tweet -> tweet.getText() != null); // Requires text
        tweetFilter = new TweetFilter(filters);

        Tweet tweetNoText = new Tweet()
                .lang("en")
                .text(null)
                .id("203");

        boolean result;
        try {
            var method = TweetFilter.class.getDeclaredMethod("applyFilterChain", Tweet.class);
            method.setAccessible(true);
            result = (boolean) method.invoke(tweetFilter, tweetNoText);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        assertFalse(result, "ERREUR : Tweet sans texte doit être rejeté si filtre demande le texte");
    }

    // Test: Constructor with null list should handle gracefully
    @org.junit.jupiter.api.Test
    void testConstructor_withNullFilterList() {
        assertDoesNotThrow(() -> new TweetFilter(null),
                "ERREUR : Constructeur doit gérer une liste de filtres null");
    }

    // Test: Constructor with empty list
    @org.junit.jupiter.api.Test
    void testConstructor_withEmptyList() {
        assertDoesNotThrow(() -> new TweetFilter(new ArrayList<>()),
                "ERREUR : Constructeur doit accepter une liste vide");
    }

    // Test: Large filter chain performance
    @org.junit.jupiter.api.Test
    void testApplyFilterChain_largeFilterChain() {
        List<TweetFilter.FilterCondition> filters = new ArrayList<>();
        // Add 10 filters
        for (int i = 0; i < 10; i++) {
            filters.add(tweet -> tweet.getLang() != null);
        }
        tweetFilter = new TweetFilter(filters);

        Tweet tweet = new Tweet().lang("en").text("Test").id("204");
        
        assertDoesNotThrow(() -> {
            var method = TweetFilter.class.getDeclaredMethod("applyFilterChain", Tweet.class);
            method.setAccessible(true);
            method.invoke(tweetFilter, tweet);
        }, "ERREUR : Doit gérer une chaîne longue de filtres");
    }

    // Test: Filter with complex logic (regex-like)
    @org.junit.jupiter.api.Test
    void testApplyFilterChain_complexFilterLogic() {
        List<TweetFilter.FilterCondition> filters = new ArrayList<>();
        // Filter tweets by hashtag pattern
        filters.add(tweet -> tweet.getText() != null && tweet.getText().matches(".*#\\w+.*"));
        tweetFilter = new TweetFilter(filters);

        Tweet tweetWithHashtag = new Tweet()
                .text("Check this out #trending")
                .lang("en")
                .id("205");

        boolean result;
        try {
            var method = TweetFilter.class.getDeclaredMethod("applyFilterChain", Tweet.class);
            method.setAccessible(true);
            result = (boolean) method.invoke(tweetFilter, tweetWithHashtag);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        assertTrue(result, "ERREUR : Tweet avec hashtag doit matcher le filtre regex");
    }

    // Test: Stop can be called multiple times safely
    @org.junit.jupiter.api.Test
    void testStop_canBeCalledMultipleTimes() {
        List<TweetFilter.FilterCondition> filters = new ArrayList<>();
        tweetFilter = new TweetFilter(filters);

        assertDoesNotThrow(() -> {
            tweetFilter.stop();
            tweetFilter.stop();
            tweetFilter.stop();
        }, "ERREUR : stop() doit être idempotent (appelable plusieurs fois)");
    }
}