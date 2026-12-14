package com.bancodigital.account.domain;

import java.time.Duration;

public class TooManyLoginAttemptsException extends RuntimeException {

    private final Duration tentarNovamenteEm;

    public TooManyLoginAttemptsException(Duration tentarNovamenteEm) {
        super("Muitas tentativas de login. Tente novamente em " + tentarNovamenteEm.toSeconds() + "s.");
        this.tentarNovamenteEm = tentarNovamenteEm;
    }

    public Duration getTentarNovamenteEm() {
        return tentarNovamenteEm;
    }
}
