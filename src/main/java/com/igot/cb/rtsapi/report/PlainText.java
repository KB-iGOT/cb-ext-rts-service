package com.igot.cb.rtsapi.report;

import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Question and option text as plain text for the CSV files. The content portal's editor saves them as HTML
 * ("&lt;p&gt;Better utilization of &lt;b&gt;digital&lt;/b&gt; technology&lt;/p&gt;"); a spreadsheet shows that as it
 * is, so the tags are taken out, line and paragraph breaks become spaces and entities (&amp;amp; &amp;nbsp; &amp;#8377;
 * …) become their characters. Text without tags or entities is returned unchanged.
 */
final class PlainText {

    /** An HTML tag: &lt; then a letter or / (so "a &lt; b" in plain text is left alone). */
    private static final Pattern TAG = Pattern.compile("</?[A-Za-z][^>]*>");
    private static final Pattern ENTITY = Pattern.compile("&(#[0-9]{1,7}|#[xX][0-9A-Fa-f]{1,6}|[A-Za-z]{2,8});");
    private static final Pattern SPACES = Pattern.compile("\\s+", Pattern.UNICODE_CHARACTER_CLASS);
    private static final Map<String, String> NAMED = Map.of("amp", "&", "lt", "<", "gt", ">", "quot", "\"",
            "apos", "'", "nbsp", " ", "ndash", "–", "mdash", "—", "rsquo", "’", "lsquo", "‘");

    private PlainText() {
    }

    static String of(String html) {
        if (html == null || (html.indexOf('<') < 0 && html.indexOf('&') < 0)) {
            return html;
        }
        String text = TAG.matcher(html).replaceAll(" ");
        Matcher m = ENTITY.matcher(text);
        StringBuilder out = new StringBuilder();
        while (m.find()) {
            m.appendReplacement(out, Matcher.quoteReplacement(decode(m.group(1), m.group())));
        }
        m.appendTail(out);
        return SPACES.matcher(out).replaceAll(" ").strip();
    }

    /** One entity: numeric (decimal or hex) or one of the common names; anything else is kept as written. */
    private static String decode(String entity, String asWritten) {
        if (entity.charAt(0) != '#') {
            return NAMED.getOrDefault(entity, asWritten);
        }
        boolean hex = entity.length() > 1 && (entity.charAt(1) == 'x' || entity.charAt(1) == 'X');
        int code = Integer.parseInt(entity.substring(hex ? 2 : 1), hex ? 16 : 10);
        return Character.isValidCodePoint(code) ? new String(Character.toChars(code)) : asWritten;
    }
}
