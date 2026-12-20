package io.github.abiodundotdev.bureau.api;

import io.github.abiodundotdev.bureau.check.CreditCheckService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class ApiErrors {
    @ExceptionHandler(CreditCheckService.ConsentException.class)
    ProblemDetail consent(CreditCheckService.ConsentException e) { return ProblemDetail.forStatusAndDetail(HttpStatus.FORBIDDEN, e.getMessage()); }
}
