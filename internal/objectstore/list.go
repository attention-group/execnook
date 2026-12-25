package objectstore

// Listing objects in one namespace.
//
// Cleanup never trusts a partial view of the bucket: a staging sweep lists
// every key under its namespace prefix before deciding anything, and a listing
// that stops early (page budget exhausted, a service answer that claims more
// keys but names no continuation, or a token that repeats) is reported as
// incomplete instead of being mistaken for the whole namespace. Callers that
// delete objects must pause when Complete is false.

import (
	"context"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"time"
)

// ListOptions tunes one namespace listing.
type ListOptions struct {
	// MaxPages bounds the number of list requests. Zero means 1000.
	MaxPages int
	// PageSize asks the service for at most this many keys per page. Zero
	// leaves the service default (1000).
	PageSize int
}

// ListedObject is one key returned by ListObjects.
type ListedObject struct {
	Key          string
	Size         int64
	ETag         string
	LastModified time.Time
}

// ObjectListing is the result of ListObjects. Complete is true only when the
// service reported the end of the listing and every page was read.
type ObjectListing struct {
	Namespace Namespace
	Objects   []ListedObject
	Complete  bool
	Pages     int
}

type listObjectsResult struct {
	XMLName               xml.Name             `xml:"ListBucketResult"`
	IsTruncated           bool                 `xml:"IsTruncated"`
	NextContinuationToken string               `xml:"NextContinuationToken"`
	Contents              []listObjectsContent `xml:"Contents"`
}

type listObjectsContent struct {
	Key          string `xml:"Key"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int64  `xml:"Size"`
}

// namespacePrefix is the key prefix that contains every object of ns for this
// client, including the configured root prefix when present.
func (c *Client) namespacePrefix(ns Namespace) string {
	prefix := string(ns) + "/"
	if c.cfg.Prefix != "" {
		prefix = c.cfg.Prefix + "/" + prefix
	}
	return prefix
}

// ListObjects lists the keys in one namespace of the bucket. The listing is
// bounded by opts.MaxPages; when the namespace does not fit, or the service
// answer cannot be followed safely, the returned listing has Complete false
// and no error: an incomplete view is an ordinary outcome a cleanup must
// pause on, not a failed read.
func (c *Client) ListObjects(ctx context.Context, ns Namespace, opts ListOptions) (ObjectListing, error) {
	if !validNamespace(ns) {
		return ObjectListing{}, fmt.Errorf("objectstore: list objects: unknown namespace %q", string(ns))
	}
	maxPages := opts.MaxPages
	if maxPages <= 0 {
		maxPages = 1000
	}
	if opts.PageSize < 0 {
		return ObjectListing{}, fmt.Errorf("objectstore: list objects: page size %d is negative", opts.PageSize)
	}
	out := ObjectListing{Namespace: ns, Objects: []ListedObject{}, Complete: false}
	prefix := c.namespacePrefix(ns)
	token := ""
	seen := make(map[string]struct{})
	for page := 0; page < maxPages; page++ {
		query := url.Values{}
		query.Set("list-type", "2")
		query.Set("prefix", prefix)
		if opts.PageSize > 0 {
			query.Set("max-keys", fmt.Sprintf("%d", opts.PageSize))
		}
		if token != "" {
			query.Set("continuation-token", token)
		}
		var result listObjectsResult
		if _, err := c.doXML(ctx, http.MethodGet, c.bucketPath("", query), nil, &result, "list-objects"); err != nil {
			return ObjectListing{}, err
		}
		out.Pages++
		for _, item := range result.Contents {
			if item.Key == "" {
				continue
			}
			modified, _ := time.Parse(time.RFC3339Nano, item.LastModified)
			out.Objects = append(out.Objects, ListedObject{
				Key:          item.Key,
				Size:         item.Size,
				ETag:         trimETag(item.ETag),
				LastModified: modified,
			})
		}
		if !result.IsTruncated {
			out.Complete = true
			sort.Slice(out.Objects, func(i, j int) bool { return out.Objects[i].Key < out.Objects[j].Key })
			return out, nil
		}
		next := result.NextContinuationToken
		if next == "" || next == token {
			// The service says more keys exist but cannot lead us to them;
			// anything read so far is a partial view, not the namespace.
			sort.Slice(out.Objects, func(i, j int) bool { return out.Objects[i].Key < out.Objects[j].Key })
			return out, nil
		}
		if _, repeat := seen[next]; repeat {
			sort.Slice(out.Objects, func(i, j int) bool { return out.Objects[i].Key < out.Objects[j].Key })
			return out, nil
		}
		seen[next] = struct{}{}
		token = next
	}
	sort.Slice(out.Objects, func(i, j int) bool { return out.Objects[i].Key < out.Objects[j].Key })
	return out, nil
}

func trimETag(value string) string {
	value = trimQuotes(value)
	return value
}

func trimQuotes(value string) string {
	if len(value) >= 2 && value[0] == '"' && value[len(value)-1] == '"' {
		return value[1 : len(value)-1]
	}
	return value
}
