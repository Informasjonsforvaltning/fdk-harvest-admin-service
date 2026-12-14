package no.fdk.harvestadmin.config

import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.security.oauth2.jwt.Jwt
import java.time.Instant

class JwtValidatorTest {
    private val issuer = "https://auth.test.fellesdatakatalog.digdir.no/realms/fdk"
    private val validator = jwtValidator(issuer, "fdk-harvest-admin")

    private fun jwt(
        iss: String = issuer,
        aud: List<String> = listOf("fdk-harvest-admin"),
        exp: Instant = Instant.now().plusSeconds(60),
    ): Jwt = Jwt
        .withTokenValue("token")
        .header("alg", "RS256")
        .issuer(iss)
        .audience(aud)
        .issuedAt(exp.minusSeconds(120))
        .expiresAt(exp)
        .build()

    @Test
    fun `accepts token with expected issuer and audience`() {
        assertFalse(validator.validate(jwt()).hasErrors())
    }

    @Test
    fun `rejects token from another issuer`() {
        assertTrue(validator.validate(jwt(iss = "https://auth.test.fellesdatakatalog.digdir.no/realms/master")).hasErrors())
    }

    @Test
    fun `rejects token without expected audience`() {
        assertTrue(validator.validate(jwt(aud = listOf("account"))).hasErrors())
    }

    @Test
    fun `rejects expired token`() {
        assertTrue(validator.validate(jwt(exp = Instant.now().minusSeconds(300))).hasErrors())
    }
}
