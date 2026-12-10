package com.rohit.chat;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * One chat message: who sent it, what they wrote, and when.
 */
public record ChatMessage(String user, String text, long timestamp) {

    // One shared JSON converter for the whole program
    private static final ObjectMapper MAPPER = new ObjectMapper();

    // Object -> JSON text
    public String toJson() {
        try {
            return MAPPER.writeValueAsString(this);
        } catch (Exception e) {
            throw new RuntimeException("Could not convert to JSON", e);
        }
    }

    // JSON text -> Object
    public static ChatMessage fromJson(String json) {
        try {
            return MAPPER.readValue(json, ChatMessage.class);
        } catch (Exception e) {
            throw new RuntimeException("Not valid chat JSON: " + json, e);
        }
    }
}