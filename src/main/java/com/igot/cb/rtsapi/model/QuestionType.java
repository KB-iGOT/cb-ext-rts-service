package com.igot.cb.rtsapi.model;

import java.util.Optional;

/** Question types. Choice types have options and a mode; free-text types have maxChars. */
public enum QuestionType {
    SINGLE(true),
    MULTI(true),
    TEXT(false),
    WORD_CLOUD(false);

    private final boolean choice;

    QuestionType(boolean choice) {
        this.choice = choice;
    }

    public boolean isChoice() {
        return choice;
    }

    public static Optional<QuestionType> parse(String value) {
        for (QuestionType t : values()) {
            if (t.name().equals(value)) {
                return Optional.of(t);
            }
        }
        return Optional.empty();
    }
}
