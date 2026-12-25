package identity

import (
	"crypto/rsa"
	"errors"
	"net/url"
	"strings"

	"github.com/golang-jwt/jwt/v5"
)

type OIDCVerifier struct {
	parser *jwt.Parser
	key    *rsa.PublicKey
}

type UserClaims struct {
	jwt.RegisteredClaims
	Scope string `json:"scope"`
}

func NewOIDCVerifier(issuer, audience string, publicKey []byte) (*OIDCVerifier, error) {
	u, err := url.Parse(issuer)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		strings.ContainsAny(issuer, "?#") || strings.TrimSpace(audience) == "" {
		return nil, errors.New("invalid OIDC issuer or audience")
	}
	key, err := jwt.ParseRSAPublicKeyFromPEM(publicKey)
	if err != nil || key.N.BitLen() < 2048 {
		return nil, errors.New("invalid OIDC RSA public key")
	}
	parser := jwt.NewParser(jwt.WithValidMethods([]string{"RS256"}), jwt.WithIssuer(issuer),
		jwt.WithAudience(audience), jwt.WithExpirationRequired(), jwt.WithIssuedAt())
	return &OIDCVerifier{parser: parser, key: key}, nil
}

func (v *OIDCVerifier) Verify(bearer string) (*UserClaims, error) {
	claims := new(UserClaims)
	_, err := v.parser.ParseWithClaims(bearer, claims, func(*jwt.Token) (any, error) {
		return v.key, nil
	})
	if err != nil || strings.TrimSpace(claims.Subject) == "" || strings.ContainsRune(claims.Subject, 0) {
		return nil, errors.New("invalid OIDC credential")
	}
	return claims, nil
}
