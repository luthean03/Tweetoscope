package tweetoscope.tweetsFilter;

import com.twitter.clientlib.model.Tweet;
import static org.junit.jupiter.api.Assertions.*;

// ------------------------------------------------------
// Tests unitaires dans la classe LangTweetFilterTest
// ------------------------------------------------------

public class LangTweetFilterTest {

    // ------------------------------------------------------
    // Tests unitaires de la méthode : match()
    // ------------------------------------------------------

    @org.junit.jupiter.api.Test
    void match_returnsTrueWhenLanguagesMatches() {
        LangTweetFilter filter = new LangTweetFilter("en");
        Tweet tweet = new Tweet().lang("en");
        assertTrue(filter.match(tweet), "ERREUR: Le Tweet en anglais devrait être accepté par le filtre");
    }

    @org.junit.jupiter.api.Test
    void match_returnsFalseWhenLanguagesDiffers() {
        LangTweetFilter filter = new LangTweetFilter("en");
        Tweet tweet = new Tweet().lang("fr");
        assertFalse(filter.match(tweet), "ERREUR: Le Tweet en français ne devrait pas être accepté par le filtre");
    }

    @org.junit.jupiter.api.Test
    void match_returnsFalseWhenTweetLangIsNull() {
        LangTweetFilter filter = new LangTweetFilter("en");
        Tweet tweet = new Tweet(); // pas de langue
        assertThrows(NullPointerException.class, () -> filter.match(tweet),
                "ERREUR: devrait lever une NullPointerException si la langue du tweet est null");
    }

    // Test: case sensitivity (doit être sensible à la casse)
    @org.junit.jupiter.api.Test
    void match_isCaseSensitive() {
        LangTweetFilter filter = new LangTweetFilter("en");
        Tweet tweet = new Tweet().lang("EN"); // majuscules
        assertFalse(filter.match(tweet), 
                "ERREUR: Le filtre doit être sensible à la casse ('en' != 'EN')");
    }

    // Test: plusieurs langages différents
    @org.junit.jupiter.api.Test
    void match_multipleLanguages() {
        LangTweetFilter filterFr = new LangTweetFilter("fr");
        LangTweetFilter filterEs = new LangTweetFilter("es");

        Tweet tweetFr = new Tweet().lang("fr");
        Tweet tweetEs = new Tweet().lang("es");
        Tweet tweetRu = new Tweet().lang("ru");

        assertTrue(filterFr.match(tweetFr), "ERREUR: Tweet français accepté par filtre français");
        assertFalse(filterFr.match(tweetEs), "ERREUR: Tweet espagnol rejeté par filtre français");
        assertFalse(filterEs.match(tweetRu), "ERREUR: Tweet russe rejeté par filtre espagnol");
    }

    // Test: langue vide vs langue valide
    @org.junit.jupiter.api.Test
    void match_emptyLanguageString() {
        LangTweetFilter filter = new LangTweetFilter("");
        Tweet tweet = new Tweet().lang("");
        assertTrue(filter.match(tweet), "ERREUR: Une langue vide devrait matcher une langue vide");
    }

    // Test: langue avec caractères spéciaux
    @org.junit.jupiter.api.Test
    void match_languageWithSpecialChars() {
        LangTweetFilter filter = new LangTweetFilter("zh-Hans");
        Tweet tweet = new Tweet().lang("zh-Hans");
        assertTrue(filter.match(tweet), "ERREUR: Doit supporter les langues avec tirets (Chinese simplified)");
    }

    // Test: comparaison avec même objet
    @org.junit.jupiter.api.Test
    void match_withIdenticalLanguages() {
        String lang = "de";
        LangTweetFilter filter = new LangTweetFilter(lang);
        Tweet tweet = new Tweet().lang(lang);
        assertTrue(filter.match(tweet), "ERREUR: Langues identiques doivent matcher");
    }

    // Test: constructor ne doit pas être null
    @org.junit.jupiter.api.Test
    void constructor_acceptsValidLanguage() {
        // Vérifier que le constructeur accepte une langue valide sans levée d'exception
        assertDoesNotThrow(() -> new LangTweetFilter("it"),
                "ERREUR: Le constructeur doit accepter une langue valide");
    }
}