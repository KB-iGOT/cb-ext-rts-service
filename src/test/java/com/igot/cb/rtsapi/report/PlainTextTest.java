package com.igot.cb.rtsapi.report;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import org.junit.jupiter.api.Test;

/** The editor's HTML as plain text for the CSV files (KB-16810). */
class PlainTextTest {

    @Test
    void tagsAreTakenOutAndBreaksBecomeSpaces() {
        assertEquals("Better utilization of digital technology and online services.",
                PlainText.of("<p>Better utilization of digital technology and online services.</p>"));
        assertEquals("One two three", PlainText.of("<p>One<br>two</p><p><strong>three</strong></p>"));
        assertEquals("Item a Item b", PlainText.of("<ul><li>Item a</li>\n<li>Item b</li></ul>"));
        assertEquals("Click here", PlainText.of("<a href=\"https://x.in/?a=1&amp;b=2\">Click here</a>"));
    }

    @Test
    void entitiesBecomeTheirCharacters() {
        assertEquals("Wealth & resources", PlainText.of("<p>Wealth &amp; resources</p>"));
        assertEquals("a < b > c \"d\" 'e'", PlainText.of("a &lt; b &gt; c &quot;d&quot; &#39;e&#39;"));
        assertEquals("No break space", PlainText.of("No&nbsp;break&nbsp;space"));
        assertEquals("₹ 100 – ₹", PlainText.of("&#8377; 100 &ndash; &#x20B9;"));
        assertEquals("&unknown; &#99999999; stays", PlainText.of("&unknown; &#99999999; stays"), "kept as written");
        assertEquals("<p> as text", PlainText.of("&lt;p&gt; as text"), "an escaped tag is text, not a tag");
    }

    @Test
    void plainTextIsLeftAsItIs() {
        String plain = "Which principle comes first?";
        assertSame(plain, PlainText.of(plain));
        assertEquals("a < b and c", PlainText.of("a < b and c"), "a lone < is not a tag");
        assertNull(PlainText.of(null));
    }
}
