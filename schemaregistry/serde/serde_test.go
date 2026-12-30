/**
 * Copyright 2024 Confluent Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package serde

import (
	"strconv"
	"strings"
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"
)

func TestGetTagsWithBackslashes(t *testing.T) {
	MaybeFail = InitFailFunc(t)

	ctx := RuleContext{
		Target: &schemaregistry.SchemaInfo{
			Metadata: &schemaregistry.Metadata{
				Tags: map[string][]string{
					`root.\field`: {"EXACT"},
					`root.\f*`:    {"WILDCARD"},
					`root.other`:  {"UNRELATED"},
				},
			},
		},
	}
	MaybeFail("matching field tags", Expect(ctx.GetTags(`root.\field`), map[string]bool{
		"EXACT":    true,
		"WILDCARD": true,
	}))
	MaybeFail("field without backslash", Expect(ctx.GetTags("root.field"), map[string]bool{}))
}

func TestGUID(t *testing.T) {
	MaybeFail = InitFailFunc(t)

	schemaID := SchemaID{
		SchemaType: "AVRO",
	}
	input := []byte{
		0x01, 0x89, 0x79, 0x17, 0x62, 0x23, 0x36, 0x41, 0x86, 0x96, 0x74, 0x29, 0x9b, 0x90,
		0xa8, 0x02, 0xe2,
	}
	schemaID.FromBytes(input)
	guid := schemaID.GUID.String()
	MaybeFail("same guids", Expect(guid, "89791762-2336-4186-9674-299b90a802e2"))

	output, err := schemaID.GUIDToBytes()
	MaybeFail("same bytes", err, Expect(output, input))
}

func TestID(t *testing.T) {
	MaybeFail = InitFailFunc(t)

	schemaID := SchemaID{
		SchemaType: "AVRO",
	}
	input := []byte{
		0x00, 0x00, 0x00, 0x00, 0x01,
	}
	schemaID.FromBytes(input)
	id := schemaID.ID
	MaybeFail("same ids", Expect(id, 1))

	output, err := schemaID.IDToBytes()
	MaybeFail("same bytes", err, Expect(output, input))
}

func TestGUIDWithMessageIndex(t *testing.T) {
	MaybeFail = InitFailFunc(t)

	schemaID := SchemaID{
		SchemaType: "PROTOBUF",
	}
	input := []byte{
		0x01, 0x89, 0x79, 0x17, 0x62, 0x23, 0x36, 0x41, 0x86, 0x96, 0x74, 0x29, 0x9b, 0x90,
		0xa8, 0x02, 0xe2, 0x06, 0x02, 0x04, 0x06,
	}
	schemaID.FromBytes(input)
	guid := schemaID.GUID.String()
	MaybeFail("same guids", Expect(guid, "89791762-2336-4186-9674-299b90a802e2"))

	msgIndexes := schemaID.MessageIndexes
	MaybeFail("same message indexes", Expect(msgIndexes, []int{1, 2, 3}))

	output, err := schemaID.GUIDToBytes()
	MaybeFail("same bytes", err, Expect(output, input))
}

func TestIdWithMessageIndexes(t *testing.T) {
	MaybeFail = InitFailFunc(t)

	schemaID := SchemaID{
		SchemaType: "PROTOBUF",
	}
	input := []byte{
		0x00, 0x00, 0x00, 0x00, 0x01, 0x06, 0x02, 0x04, 0x06,
	}
	schemaID.FromBytes(input)
	id := schemaID.ID
	MaybeFail("same ids", Expect(id, 1))

	msgIndexes := schemaID.MessageIndexes
	MaybeFail("same message indexes", Expect(msgIndexes, []int{1, 2, 3}))

	output, err := schemaID.IDToBytes()
	MaybeFail("same bytes", err, Expect(output, input))
}

func TestReadMessageIndexes(t *testing.T) {
	MaybeFail = InitFailFunc(t)

	// count=0 shorthand: 1 byte consumed, indexes=[0]
	bytesRead, indexes, err := readMessageIndexes([]byte{0x00, 0x0a, 0x05, 0x68, 0x65, 0x6c, 0x6c, 0x6f})
	MaybeFail("zero count", err, Expect(indexes, []int{0}), Expect(bytesRead, 1))

	// 0x09 = raw 9, zigzag = -5 (e.g. field 1, wire type 1 in protobuf): negative count
	// should return an error indicating message indexes are absent or malformed
	_, _, err = readMessageIndexes([]byte{0x09, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00})
	if err == nil || err.Error() != "message indexes are absent or malformed" {
		t.Errorf("negative count: expected error 'message indexes are absent or malformed', got %v", err)
	}

	// 0x0a = count 5 (field 1, wire type 2 in protobuf), 0x05 = raw 5, zigzag = -3:
	// positive count but first index is negative — should return an error
	_, _, err = readMessageIndexes([]byte{0x0a, 0x05, 0x68, 0x65, 0x6c, 0x6c, 0x6f})
	if err == nil || err.Error() != "message indexes are absent or malformed" {
		t.Errorf("negative first index: expected error 'message indexes are absent or malformed', got %v", err)
	}

	// valid positive indexes: 0x06 = count 3, then indexes 1, 2, 3 (zigzag: 0x02 0x04 0x06)
	bytesRead, indexes, err = readMessageIndexes([]byte{0x06, 0x02, 0x04, 0x06})
	MaybeFail("valid indexes", err, Expect(indexes, []int{1, 2, 3}), Expect(bytesRead, 4))

	// empty payload — should return an error indicating message indexes are absent or malformed
	_, _, err = readMessageIndexes([]byte{})
	if err == nil || err.Error() != "message indexes are absent or malformed" {
		t.Errorf("empty payload: expected error 'message indexes are absent or malformed', got %v", err)
	}
}

func TestSchemaCacheKey(t *testing.T) {
	base := schemaregistry.SchemaInfo{Schema: `{"type":"string"}`, SchemaType: "AVRO"}

	// No references, metadata or rule set: key is type and text only, and
	// stable across calls.
	if got, want := SchemaCacheKey(base), "text:AVRO:"+base.Schema; got != want {
		t.Errorf("text key: got %q, want %q", got, want)
	}
	first := SchemaCacheKey(base)
	if first != SchemaCacheKey(base) {
		t.Error("text key is not stable")
	}

	// Schema type is part of the identity, and cannot bleed into the text.
	otherType := base
	otherType.SchemaType = "JSON"
	if SchemaCacheKey(base) == SchemaCacheKey(otherType) {
		t.Error("different schema types share a key")
	}
	bleed := schemaregistry.SchemaInfo{Schema: "AVRO:" + base.Schema, SchemaType: ""}
	if SchemaCacheKey(base) == SchemaCacheKey(bleed) {
		t.Error("schema type bled into schema text")
	}

	// References, metadata and rule sets keep the full identity: same text,
	// different context, different key.
	withRef := base
	withRef.References = []schemaregistry.Reference{{Name: "ref", Subject: "ref-subject", Version: 1}}
	otherRef := base
	otherRef.References = []schemaregistry.Reference{{Name: "ref", Subject: "ref-subject", Version: 2}}
	withMetadata := base
	withMetadata.Metadata = &schemaregistry.Metadata{Properties: map[string]string{"k": "v"}}
	emptyMetadata := base
	emptyMetadata.Metadata = &schemaregistry.Metadata{}
	withRules := base
	withRules.RuleSet = &schemaregistry.RuleSet{DomainRules: []schemaregistry.Rule{{Name: "rule"}}}
	emptyRules := base
	emptyRules.RuleSet = &schemaregistry.RuleSet{}

	seen := map[string]string{SchemaCacheKey(base): "base"}
	for name, info := range map[string]schemaregistry.SchemaInfo{
		"reference v1":   withRef,
		"reference v2":   otherRef,
		"metadata":       withMetadata,
		"empty metadata": emptyMetadata,
		"rules":          withRules,
		"empty rules":    emptyRules,
	} {
		key := SchemaCacheKey(info)
		if !strings.HasPrefix(key, "full:") {
			t.Errorf("%s: key %q is not a full key", name, key)
		}
		if prev, ok := seen[key]; ok {
			t.Errorf("%s: key collides with %s", name, prev)
		}
		seen[key] = name
	}

	// Non-standard schema types use the length-prefixed form, which stays
	// injective for digit-leading and colon-bearing types.
	custom := schemaregistry.SchemaInfo{Schema: "C", SchemaType: "A:B"}
	customBleed := schemaregistry.SchemaInfo{Schema: "B:C", SchemaType: "A"}
	digitType := schemaregistry.SchemaInfo{Schema: base.Schema, SchemaType: "4AVRO"}
	for name, pair := range map[string][2]schemaregistry.SchemaInfo{
		"colon type bleed": {custom, customBleed},
		"digit type":       {digitType, base},
	} {
		if SchemaCacheKey(pair[0]) == SchemaCacheKey(pair[1]) {
			t.Errorf("%s: keys collide", name)
		}
	}

	// Empty non-nil references are the same identity as no references.
	emptyRefs := base
	emptyRefs.References = []schemaregistry.Reference{}
	if SchemaCacheKey(emptyRefs) != SchemaCacheKey(base) {
		t.Error("empty references should key like no references")
	}

	// A text key cannot collide with a full key, even when the schema text
	// is crafted to look like one.
	crafted := schemaregistry.SchemaInfo{Schema: SchemaCacheKey(withRef), SchemaType: "AVRO"}
	if SchemaCacheKey(crafted) == SchemaCacheKey(withRef) {
		t.Error("crafted schema text collides with a full key")
	}
}

var schemaCacheKeySink string

func BenchmarkSchemaCacheKey(b *testing.B) {
	for _, size := range []int{207, 2048, 20480} {
		schema := schemaregistry.SchemaInfo{
			Schema:     strings.Repeat("x", size),
			SchemaType: "AVRO",
		}
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				schemaCacheKeySink = SchemaCacheKey(schema)
			}
		})
	}
}
