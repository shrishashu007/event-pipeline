package com.engagement.app.web;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.List;

/**
 * The one shape every error response uses: {@code {"error": "CODE", "details": [{"field", "problem"}]}}.
 * {@code details} is left out when there is nothing to add.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record ApiError(String error, List<Detail> details) {

    public record Detail(String field, String problem) {}

    public static ApiError of(String error) {
        return new ApiError(error, null);
    }

    public static ApiError of(String error, List<Detail> details) {
        return new ApiError(error, List.copyOf(details));
    }
}
