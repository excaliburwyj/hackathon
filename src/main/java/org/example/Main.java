package org.example;

import java.io.IOException;

public class Main {
    public static void main(String[] args) throws IOException {
        GraphStorage builder = new GraphStorage();
        builder.build("F:\\files\\hackathon\\sf01.csv", "F:\\files\\hackathon\\output");
    }
}