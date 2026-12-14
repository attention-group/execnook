package objectstore

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"sort"
	"strings"
)

// sigV4 algorithm name, fixed by the service.
const sigV4Algorithm = "AWS4-HMAC-SHA256"

// sign adds the SigV4 headers to one request. The signed header set is fixed
// (host, content-type when present, the x-amz-* headers the adapter sets) rather
// than "everything currently in the map": the HTTP transport may add headers
// such as Accept-Encoding after signing, and a signature that covered them
// would not verify.
func (c *Client) sign(req *http.Request, payloadHash string) {
	amzDate := c.now().UTC().Format("20060102T150405Z")
	scope, canonicalRequest, signedHeaders := c.canonicalRequest(req, payloadHash, amzDate)

	stringToSign := strings.Join([]string{
		sigV4Algorithm,
		amzDate,
		scope,
		sha256Hex([]byte(canonicalRequest)),
	}, "\n")

	dateStamp := amzDate[:len("20060102")]
	key := signingKey(c.cfg.SecretKey, dateStamp, c.cfg.Region, "s3")
	signature := hex.EncodeToString(hmacSHA256(key, []byte(stringToSign)))

	req.Header.Set("Authorization", sigV4Algorithm+
		" Credential="+c.cfg.AccessKey+"/"+scope+
		", SignedHeaders="+signedHeaders+
		", Signature="+signature)
}

// canonicalRequest builds the SigV4 canonical request for one signed request and
// reports the credential scope and signed header list. It is separate from sign
// so the exact text can be asserted in a test: a signature that does not verify
// is almost always a canonical request the service read differently.
func (c *Client) canonicalRequest(req *http.Request, payloadHash, amzDate string) (scope, canonical, signedHeaders string) {
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if c.cfg.SessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", c.cfg.SessionToken)
	}

	names := []string{"host", "x-amz-content-sha256", "x-amz-date"}
	if _, ok := req.Header["Content-Type"]; ok {
		names = append(names, "content-type")
	}
	if c.cfg.SessionToken != "" {
		names = append(names, "x-amz-security-token")
	}
	for name := range req.Header {
		lower := strings.ToLower(name)
		if strings.HasPrefix(lower, "x-amz-meta-") {
			names = append(names, lower)
		}
	}
	sort.Strings(names)
	names = uniqueStrings(names)

	var canonicalHeaders strings.Builder
	for _, name := range names {
		value := ""
		if name == "host" {
			value = req.URL.Host
		} else {
			value = strings.Join(req.Header.Values(name), ",")
		}
		canonicalHeaders.WriteString(name)
		canonicalHeaders.WriteByte(':')
		canonicalHeaders.WriteString(strings.Join(strings.Fields(value), " "))
		canonicalHeaders.WriteByte('\n')
	}
	signedHeaders = strings.Join(names, ";")

	scope = strings.Join([]string{amzDate[:len("20060102")], c.cfg.Region, "s3", "aws4_request"}, "/")
	canonical = strings.Join([]string{
		req.Method,
		req.URL.EscapedPath(),
		req.URL.RawQuery,
		canonicalHeaders.String(),
		signedHeaders,
		payloadHash,
	}, "\n")
	return scope, canonical, signedHeaders
}

// signingKey derives the date/region/service key the signature is computed
// with. Each step is HMAC-SHA256 over the previous key, as the specification
// requires; the leading "AWS4" prefix is part of the first key.
func signingKey(secret, dateStamp, region, service string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secret), []byte(dateStamp))
	kRegion := hmacSHA256(kDate, []byte(region))
	kService := hmacSHA256(kRegion, []byte(service))
	return hmacSHA256(kService, []byte("aws4_request"))
}

func hmacSHA256(key, data []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(data)
	return mac.Sum(nil)
}

func uniqueStrings(v []string) []string {
	if len(v) == 0 {
		return v
	}
	out := v[:1]
	for _, s := range v[1:] {
		if s != out[len(out)-1] {
			out = append(out, s)
		}
	}
	return out
}
