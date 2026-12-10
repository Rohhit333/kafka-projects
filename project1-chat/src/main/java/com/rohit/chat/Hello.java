package com.rohit.chat;

import java.util.Scanner;

public class Hello {

    public static void main(String[] args) {
        // Use the first command-line argument as the greeting, or "Hello" if none was given
        String greeting = args.length > 0 ? args[0] : "Hello";

        Scanner scanner = new Scanner(System.in);
        System.out.print("What's your name? ");
        String name = scanner.nextLine().trim();

        System.out.println(makeMessage(greeting, name));
        System.out.println("Type anything. Type 'exit' to quit.");

        int lineCount = 0;

        while (scanner.hasNextLine()) {
            String text = scanner.nextLine().trim();

            if (text.equalsIgnoreCase("exit")) {
                break;          // leave the loop completely
            }

            if (text.isEmpty()) {
                continue;       // skip the rest of this round, go back to the top of the loop
            }

            lineCount++;
            System.out.println("You said (#" + lineCount + "): " + text);
        }

        System.out.println("Bye " + name + "! You typed " + lineCount + " lines.");
    }

    // Our own method: takes two Strings, gives back (returns) one String
    static String makeMessage(String greeting, String name) {
        return greeting + ", " + name + "! Welcome to Kafka learning.";
    }
}