package com.igot.cb.rtsapi.common;

/** A file returned by a REST API in place of the JSON envelope (errors are still the envelope). */
public record ApiFile(String fileName, String contentType, byte[] content) {
}
