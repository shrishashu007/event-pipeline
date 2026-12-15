package com.engagement.pipeline.demo;

/** How many generated submissions were accepted, and how many were refused (pipeline full or shutting down). */
public record LoadResult(int accepted, int rejected) {}
