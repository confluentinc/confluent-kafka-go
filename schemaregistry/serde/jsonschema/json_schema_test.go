/**
 * Copyright 2022 Confluent Inc.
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

package jsonschema

import (
	"encoding/base64"
	"errors"

	_ "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/rules/cel"
	_ "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/rules/encryption/awskms"
	_ "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/rules/encryption/azurekms"
	_ "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/rules/encryption/gcpkms"
	_ "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/rules/encryption/hcvault"
	_ "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/rules/encryption/localkms"
	_ "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/rules/jsonata"

	"encoding/json"
	"strings"
	"testing"

	"github.com/invopop/jsonschema"

	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde"
)

const (
	rootSchema = `
{
  "type": "object",
  "properties": {
    "OtherField": { "$ref": "DemoSchema" }
  }
}
`
	demoSchema = `
{
  "type": "object",
  "properties": {
    "IntField": { "type": "integer" },
    "DoubleField": { "type": "number" },
    "StringField": { 
       "type": "string",
       "confluent:tags": [ "PII" ]
    },
    "BoolField": { "type": "boolean" },
    "BytesField": { 
       "type": "string",
       "contentEncoding": "base64",
       "confluent:tags": [ "PII" ]
    }
  }
}
`
	demoSchemaWithNullable = `
{
  "type": "object",
  "properties": {
    "IntField": { "type": "integer" },
    "DoubleField": { "type": "number" },
    "StringField": { 
       "type": ["string", "null"],
       "confluent:tags": [ "PII" ]
    },
    "BoolField": { "type": "boolean" },
    "BytesField": { 
       "type": "string",
       "contentEncoding": "base64",
       "confluent:tags": [ "PII" ]
    }
  }
}
`
	demoSchemaWithUnion = `
{
  "type": "object",
  "properties": {
    "IntField": { "type": "integer" },
    "DoubleField": { "type": "number" },
    "StringField": { 
      "oneOf": [
        {
          "type": "null"
        },
        {
          "type": "string"
        }
      ],
      "confluent:tags": [ "PII" ]
    },
    "BoolField": { "type": "boolean" },
    "BytesField": { 
       "type": "string",
       "contentEncoding": "base64",
       "confluent:tags": [ "PII" ]
    }
  }
}
`
	demoSchemaNested = `
{
  "type": "object",
  "properties": {
    "OtherField": {
	  "type": "object",
	  "properties": {
		"IntField": { "type": "integer" },
		"DoubleField": { "type": "number" },
		"StringField": { 
		   "type": "string",
		   "confluent:tags": [ "PII" ]
		},
		"BoolField": { "type": "boolean" },
		"BytesField": { 
		   "type": "string",
		   "contentEncoding": "base64",
		   "confluent:tags": [ "PII" ]
		}
	  }
    }
  }
}
`
	complexSchema = `
{
  "type": "object",
  "properties": {
    "ArrayField": { 
      "type": "array",
      "items": {
        "type": "string"
      }
    },
    "ObjectField": { 
      "type": "object",
      "properties": {
        "StringField": { "type": "string" }
      }
    },
    "UnionField": { 
      "oneOf": [
        {
          "type": "null"
        },
        {
          "type": "string"
        }
      ],
      "confluent:tags": [ "PII" ]
    }
  }
}
`
	widgetSchema = `
{
  "type": "object",
  "properties": {
    "name": { 
       "type": "string",
       "confluent:tags": [ "PII" ]
    },
    "size": { "type": "number" },
    "version": { "type": "integer" }
  }
}
`
	newWidgetSchema = `
{
  "type": "object",
  "properties": {
    "name": { 
       "type": "string",
       "confluent:tags": [ "PII" ]
    },
    "height": { "type": "number" },
    "version": { "type": "integer" }
  }
}
`
	newerWidgetSchema = `
{
  "type": "object",
  "properties": {
    "name": { 
       "type": "string",
       "confluent:tags": [ "PII" ]
    },
    "length": { "type": "number" },
    "version": { "type": "integer" }
  }
}
`
	pairASchema = `
{
"type": "object",
"properties": {
"a": { "type": "string" }
},
"required": ["a"],
"additionalProperties": true
}
`
	pairABSchema = `
{
  "type": "object",
  "properties": {
    "a": { "type": "string" },
    "b": { "type": "integer" }
  },
  "required": ["a", "b"],
  "additionalProperties": false
}
`
	defSchema = `
{
	"$schema" : "http://json-schema.org/draft-07/schema#",
	"additionalProperties" : false,
	"definitions" : {
		"Address" : {
			"additionalProperties" : false,
			"properties" : {
				"doornumber" : {
					"type" : "integer"
				},
				"doorpin" : {
					"confluent:tags" : [ "PII" ],
					"type" : "string"
				}
			},
			"type" : "object"
		}
	},
	"properties" : {
		"address" : {
			"$ref" : "#/definitions/Address"
		},
		"name" : {
			"confluent:tags" : [ "PII" ],
			"type" : "string"
		}
	},
	"title" : "Sample Event",
	"type" : "object"
}
`
	messageSchema = `
	{

        "type": "object",
        "properties": {
            "messageType": {
                "type": "string"
            },
            "version": {
                "type": "string"
            },
            "payload": {
                "type": "object",
                "oneOf": [
                    {
                        "$ref": "#/$defs/authentication_request"
                    },
                    {
                        "$ref": "#/$defs/authentication_status"
                    }
                ]
            }
        },
        "required": [
            "payload",
            "messageType",
            "version"
        ],
        "$defs": {
            "authentication_request": {
                "properties": {
                    "messageId": {
                        "type": "string",
                        "confluent:tags": ["PII"]
                    },
                    "timestamp": {
                        "type": "integer",
                        "minimum": 0
                    },
                    "requestId": {
                        "type": "string"
                    }
                },
                "required": [
                    "messageId",
                    "timestamp"
                ]
            },
            "authentication_status": {
                "properties": {
                    "messageId": {
                        "type": "string",
                        "confluent:tags": ["PII"]
                    },
                    "authType": {
                        "type": [
                            "string",
                            "null"
                        ]
                    }
                },
                "required": [
                    "messageId",
                    "authType"
                ]
            }
        }
    }
`
	allOfSchema = `
{
    "type": "object",
    "properties": {
        "pins": {
            "type": "object",
            "allOf": [
                {
                    "properties": {
                        "pin": {
                            "confluent:tags": ["PII"],
                            "type": ["string", "null"]
                        }
                    }
                },
                {
                    "properties": {
                        "npin": {
                            "confluent:tags": ["PII"],
                            "type": ["string", "null"]
                        }
                    }
                }
            ]
        }
    }
}
`
	nestedAnyOfSchema = `
{
    "type": "object",
    "properties": {
        "pins": {
            "type": "object",
            "anyOf": [
                {
                    "properties": {
                        "pin": {
                            "confluent:tags": ["PII"],
                            "type": ["string", "null"]
                        }
                    }
                },
                {
                    "properties": {
                        "npin": {
                            "confluent:tags": ["PII"],
                            "type": ["string", "null"]
                        }
                    }
                }
            ]
        }
    }
}
`
	siblingAnyOfSchema = `
{
    "type": "object",
    "properties": {
        "pins": {
            "type": "object",
            "anyOf": [
                { "required": ["pin"] },
                { "required": ["npin"] }
            ],
            "properties": {
                "pin": {
                    "confluent:tags": ["PII"],
                    "type": ["string", "null"]
                },
                "npin": {
                    "confluent:tags": ["PII"],
                    "type": ["string", "null"]
                }
            }
        }
    }
}
`
	schemaWithFormats = `
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "type": "object",
  "properties": {
    "email": {
      "type": "string",
      "format": "email"
    },
    "date": {
      "type": "string",
      "format": "date"
    },
    "uri": {
      "type": "string",
      "format": "uri"
    }
  }
}
`

	schemaWithContent = `
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "type": "object",
  "properties": {
    "encodedData": {
      "type": "string",
      "contentEncoding": "base64"
    },
    "jsonData": {
      "type": "string",
      "contentMediaType": "application/json"
    }
  }
}
`

	schemaCombined = `
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "type": "object",
  "properties": {
    "email": {
      "type": "string",
      "format": "email"
    },
    "encodedData": {
      "type": "string",
      "contentEncoding": "base64"
    }
  }
}
`
)

func testMessageFactory1(subject string, name string) (interface{}, error) {
	return &OldWidget{}, nil
}

func testMessageFactory2(subject string, name string) (interface{}, error) {
	return &NewWidget{}, nil
}

func testMessageFactory3(subject string, name string) (interface{}, error) {
	return &NewerWidget{}, nil
}

func testMessageFactoryPairA(subject string, name string) (interface{}, error) {
	return &PairA{}, nil
}

func TestJSONSchemaSerdeWithSimple(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.EnableValidation = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	obj := JSONDemoSchema{}
	obj.IntField = 123
	obj.DoubleField = 45.67
	obj.StringField = "hi"
	obj.BoolField = true
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 1})
	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deserConfig.EnableValidation = true
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	var newobj JSONDemoSchema
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj, obj))

	// serialize second object
	obj = JSONDemoSchema{}
	obj.IntField = 123
	obj.DoubleField = 45.67
	obj.StringField = "bye"
	obj.BoolField = true
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 1})
	bytes, err = ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj, obj))
}

func TestJSONSchemaSerdeWithGuidInHeader(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	ser, err := NewSerializer(client, serde.ValueSerde, NewSerializerConfig())
	serde.MaybeFail("Serializer configuration", err)

	ser.SchemaIDSerializer = serde.HeaderSchemaIDSerializer

	obj := JSONDemoSchema{}
	obj.IntField = 123
	obj.DoubleField = 45.67
	obj.StringField = "hi"
	obj.BoolField = true
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 1})
	headers, bytes, err := ser.SerializeWithHeaders("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deser, err := NewDeserializer(client, serde.ValueSerde, NewDeserializerConfig())
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	var newobj JSONDemoSchema
	err = deser.DeserializeWithHeadersInto("topic1", headers, bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj, obj))

	// serialize second object
	obj = JSONDemoSchema{}
	obj.IntField = 123
	obj.DoubleField = 45.67
	obj.StringField = "bye"
	obj.BoolField = true
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 1})
	headers, bytes, err = ser.SerializeWithHeaders("topic1", &obj)
	serde.MaybeFail("serialization", err)

	err = deser.DeserializeWithHeadersInto("topic1", headers, bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj, obj))
}

func TestJSONSchemaSerdeWithSimpleMap(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.EnableValidation = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	obj := make(map[string]interface{})
	obj["IntField"] = 123
	obj["DoubleField"] = 45.67
	obj["StringField"] = "hi"
	obj["BoolField"] = true
	obj["BytesField"] = base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 1})
	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deserConfig.EnableValidation = true
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	// JSON decoding produces floats
	obj["IntField"] = 123.0

	var newobj map[string]interface{}
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj, obj))
}

func TestJSONSchemaSerdeWithNested(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	ser, err := NewSerializer(client, serde.ValueSerde, NewSerializerConfig())
	serde.MaybeFail("Serializer configuration", err)

	nested := JSONDemoSchema{}
	nested.IntField = 123
	nested.DoubleField = 45.67
	nested.StringField = "hi"
	nested.BoolField = true
	nested.BytesField = base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 1})
	obj := JSONNestedTestRecord{
		OtherField: nested,
	}
	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deser, err := NewDeserializer(client, serde.ValueSerde, NewDeserializerConfig())
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	var newobj JSONNestedTestRecord
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj, obj))
}

func TestJSONSchemaSerdeWithReferences(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true

	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	info := schemaregistry.SchemaInfo{
		Schema:     demoSchema,
		SchemaType: "JSON",
	}

	id, err := client.Register("demo-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	info = schemaregistry.SchemaInfo{
		Schema:     rootSchema,
		SchemaType: "JSON",
		References: []schemaregistry.Reference{
			{
				Name:    "DemoSchema",
				Subject: "demo-value",
				Version: 1,
			},
		},
	}

	id, err = client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	nested := JSONDemoSchema{}
	nested.IntField = 123
	nested.DoubleField = 45.67
	nested.StringField = "hi"
	nested.BoolField = true
	nested.BytesField = base64.StdEncoding.EncodeToString([]byte{1, 2})
	obj := JSONNestedTestRecord{}
	obj.OtherField = nested

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	var newobj JSONNestedTestRecord
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(&newobj, &obj))
}

func TestFailingJSONSchemaValidationWithSimple(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.EnableValidation = true
	// We don't want to risk registering one instead of using the already registered one
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	obj := JSONDemoSchema{}
	jschema := jsonschema.Reflect(obj)
	raw, err := json.Marshal(jschema)
	serde.MaybeFail("Schema marshalling", err)
	info := schemaregistry.SchemaInfo{
		Schema:     string(raw),
		SchemaType: "JSON",
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	_, err = ser.Serialize("topic1", &obj)
	if err != nil {
		t.Errorf("Expected no validation error, found %s", err)
	}

	diffObj := DifferentJSONDemoSchema{}
	_, err = ser.Serialize("topic1", &diffObj)
	if err == nil || !strings.Contains(err.Error(), "jsonschema") {
		t.Errorf("Expected validation error, found %s", err)
	}
}

func TestJSONSchemaSerializerValidationAssertFlags(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)

	testCases := []struct {
		name          string
		assertFormat  bool
		assertContent bool
		schema        string
		topic         string
		validObj      map[string]interface{}
		invalidObj    map[string]interface{}
		expectError   bool
		errorContains []string
	}{
		{
			name:          "AssertFormat enabled - valid email",
			assertFormat:  true,
			assertContent: false,
			schema:        schemaWithFormats,
			topic:         "assert-format-valid",
			validObj: map[string]interface{}{
				"email": "test@example.com",
				"date":  "2024-01-01",
				"uri":   "https://example.com",
			},
			expectError: false,
		},
		{
			name:          "AssertFormat enabled - invalid email",
			assertFormat:  true,
			assertContent: false,
			schema:        schemaWithFormats,
			topic:         "assert-format-invalid-email",
			invalidObj: map[string]interface{}{
				"email": "not-an-email",
				"date":  "2024-01-01",
				"uri":   "https://example.com",
			},
			expectError:   true,
			errorContains: []string{"jsonschema", "email"},
		},
		{
			name:          "AssertFormat enabled - invalid date",
			assertFormat:  true,
			assertContent: false,
			schema:        schemaWithFormats,
			topic:         "assert-format-invalid-date",
			invalidObj: map[string]interface{}{
				"email": "test@example.com",
				"date":  "not-a-date",
				"uri":   "https://example.com",
			},
			expectError:   true,
			errorContains: []string{"jsonschema", "date"},
		},
		{
			name:          "AssertFormat enabled - invalid URI",
			assertFormat:  true,
			assertContent: false,
			schema:        schemaWithFormats,
			topic:         "assert-format-invalid-uri",
			invalidObj: map[string]interface{}{
				"email": "test@example.com",
				"date":  "2024-01-01",
				"uri":   "not a valid uri",
			},
			expectError:   true,
			errorContains: []string{"jsonschema", "uri"},
		},
		{
			name:          "AssertContent enabled - valid content",
			assertFormat:  false,
			assertContent: true,
			schema:        schemaWithContent,
			topic:         "assert-content-valid",
			validObj: map[string]interface{}{
				"encodedData": base64.StdEncoding.EncodeToString([]byte("test data")),
				"jsonData":    `{"key":"value"}`,
			},
			expectError: false,
		},
		{
			name:          "AssertContent enabled - invalid base64",
			assertFormat:  false,
			assertContent: true,
			schema:        schemaWithContent,
			topic:         "assert-content-invalid-base64",
			invalidObj: map[string]interface{}{
				"encodedData": "not-valid-base64!@#$%",
				"jsonData":    `{"key":"value"}`,
			},
			expectError:   true,
			errorContains: []string{"jsonschema"},
		},
		{
			name:          "AssertContent enabled - invalid JSON",
			assertFormat:  false,
			assertContent: true,
			schema:        schemaWithContent,
			topic:         "assert-content-invalid-json",
			invalidObj: map[string]interface{}{
				"encodedData": base64.StdEncoding.EncodeToString([]byte("test data")),
				"jsonData":    "not valid json {",
			},
			expectError:   true,
			errorContains: []string{"jsonschema"},
		},
		{
			name:          "AssertContent disabled - invalid content",
			assertFormat:  false,
			assertContent: false,
			schema:        schemaWithContent,
			topic:         "assert-content-disabled",
			invalidObj: map[string]interface{}{
				"encodedData": "not-valid-base64!@#$%",
				"jsonData":    "not valid json {",
			},
			expectError: false,
		},
		{
			name:          "Both flags enabled - valid",
			assertFormat:  true,
			assertContent: true,
			schema:        schemaCombined,
			topic:         "both-flags-valid",
			validObj: map[string]interface{}{
				"email":       "test@example.com",
				"encodedData": base64.StdEncoding.EncodeToString([]byte("data")),
			},
			expectError: false,
		},
		{
			name:          "Both flags enabled - invalid email",
			assertFormat:  true,
			assertContent: true,
			schema:        schemaCombined,
			topic:         "both-flags-invalid-email",
			invalidObj: map[string]interface{}{
				"email":       "not-an-email",
				"encodedData": base64.StdEncoding.EncodeToString([]byte("data")),
			},
			expectError: true,
		},
		{
			name:          "Both flags enabled - invalid encoding",
			assertFormat:  true,
			assertContent: true,
			schema:        schemaCombined,
			topic:         "both-flags-invalid-encoding",
			invalidObj: map[string]interface{}{
				"email":       "test@example.com",
				"encodedData": "not-valid-base64!@#",
			},
			expectError: true,
		},
		{
			name:          "Both flags enabled - both invalid",
			assertFormat:  true,
			assertContent: true,
			schema:        schemaCombined,
			topic:         "both-flags-both-invalid",
			invalidObj: map[string]interface{}{
				"email":       "not-an-email",
				"encodedData": "not-valid-base64!@#",
			},
			expectError: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			conf := schemaregistry.NewConfig("mock://")
			client, err := schemaregistry.NewClient(conf)
			serde.MaybeFail("Schema Registry configuration", err)

			serConfig := NewSerializerConfig()
			serConfig.EnableValidation = true
			serConfig.AssertFormat = tc.assertFormat
			serConfig.AssertContent = tc.assertContent
			serConfig.AutoRegisterSchemas = false
			serConfig.UseLatestVersion = true
			ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
			serde.MaybeFail("Serializer configuration", err)

			info := schemaregistry.SchemaInfo{
				Schema:     tc.schema,
				SchemaType: "JSON",
			}

			id, err := client.Register(tc.topic+"-value", info, false)
			serde.MaybeFail("Schema registration", err)
			if id <= 0 {
				t.Errorf("Expected valid schema id, found %d", id)
			}

			var obj map[string]interface{}
			if tc.validObj != nil {
				obj = tc.validObj
			} else {
				obj = tc.invalidObj
			}

			_, err = ser.Serialize(tc.topic, &obj)

			if tc.expectError {
				if err == nil {
					t.Errorf("Expected validation error but got none")
				} else if len(tc.errorContains) > 0 {
					foundAny := false
					for _, substring := range tc.errorContains {
						if strings.Contains(err.Error(), substring) {
							foundAny = true
							break
						}
					}
					if !foundAny {
						t.Errorf("Expected error to contain one of %v, found: %s", tc.errorContains, err)
					}
				}
			} else {
				if err != nil {
					t.Errorf("Expected no validation error, found: %s", err)
				}
			}
		})
	}
}

func TestJSONSchemaDeserializerValidationAssertFlags(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)

	testCases := []struct {
		name          string
		assertFormat  bool
		assertContent bool
		schema        string
		topic         string
		validObj      map[string]interface{}
		invalidObj    map[string]interface{}
		expectError   bool
		errorContains []string
	}{
		{
			name:          "AssertFormat enabled - valid email",
			assertFormat:  true,
			assertContent: false,
			schema:        schemaWithFormats,
			topic:         "deser-assert-format-valid",
			validObj: map[string]interface{}{
				"email": "test@example.com",
				"date":  "2024-01-01",
				"uri":   "https://example.com",
			},
			expectError: false,
		},
		{
			name:          "AssertFormat enabled - invalid email",
			assertFormat:  true,
			assertContent: false,
			schema:        schemaWithFormats,
			topic:         "deser-assert-format-invalid-email",
			invalidObj: map[string]interface{}{
				"email": "not-an-email",
				"date":  "2024-01-01",
				"uri":   "https://example.com",
			},
			expectError:   true,
			errorContains: []string{"jsonschema", "email"},
		},
		{
			name:          "AssertFormat enabled - invalid date",
			assertFormat:  true,
			assertContent: false,
			schema:        schemaWithFormats,
			topic:         "deser-assert-format-invalid-date",
			invalidObj: map[string]interface{}{
				"email": "test@example.com",
				"date":  "not-a-date",
				"uri":   "https://example.com",
			},
			expectError:   true,
			errorContains: []string{"jsonschema", "date"},
		},
		{
			name:          "AssertFormat enabled - invalid URI",
			assertFormat:  true,
			assertContent: false,
			schema:        schemaWithFormats,
			topic:         "deser-assert-format-invalid-uri",
			invalidObj: map[string]interface{}{
				"email": "test@example.com",
				"date":  "2024-01-01",
				"uri":   "not a valid uri",
			},
			expectError:   true,
			errorContains: []string{"jsonschema", "uri"},
		},
		{
			name:          "AssertContent enabled - valid content",
			assertFormat:  false,
			assertContent: true,
			schema:        schemaWithContent,
			topic:         "deser-assert-content-valid",
			validObj: map[string]interface{}{
				"encodedData": base64.StdEncoding.EncodeToString([]byte("test data")),
				"jsonData":    `{"key":"value"}`,
			},
			expectError: false,
		},
		{
			name:          "AssertContent enabled - invalid base64",
			assertFormat:  false,
			assertContent: true,
			schema:        schemaWithContent,
			topic:         "deser-assert-content-invalid-base64",
			invalidObj: map[string]interface{}{
				"encodedData": "not-valid-base64!@#$%",
				"jsonData":    `{"key":"value"}`,
			},
			expectError:   true,
			errorContains: []string{"jsonschema"},
		},
		{
			name:          "AssertContent enabled - invalid JSON",
			assertFormat:  false,
			assertContent: true,
			schema:        schemaWithContent,
			topic:         "deser-assert-content-invalid-json",
			invalidObj: map[string]interface{}{
				"encodedData": base64.StdEncoding.EncodeToString([]byte("test data")),
				"jsonData":    "not valid json {",
			},
			expectError:   true,
			errorContains: []string{"jsonschema"},
		},
		{
			name:          "AssertContent disabled - invalid content",
			assertFormat:  false,
			assertContent: false,
			schema:        schemaWithContent,
			topic:         "deser-assert-content-disabled",
			invalidObj: map[string]interface{}{
				"encodedData": "not-valid-base64!@#$%",
				"jsonData":    "not valid json {",
			},
			expectError: false,
		},
		{
			name:          "Both flags enabled - valid",
			assertFormat:  true,
			assertContent: true,
			schema:        schemaCombined,
			topic:         "deser-both-flags-valid",
			validObj: map[string]interface{}{
				"email":       "test@example.com",
				"encodedData": base64.StdEncoding.EncodeToString([]byte("data")),
			},
			expectError: false,
		},
		{
			name:          "Both flags enabled - invalid email",
			assertFormat:  true,
			assertContent: true,
			schema:        schemaCombined,
			topic:         "deser-both-flags-invalid-email",
			invalidObj: map[string]interface{}{
				"email":       "not-an-email",
				"encodedData": base64.StdEncoding.EncodeToString([]byte("data")),
			},
			expectError: true,
		},
		{
			name:          "Both flags enabled - invalid encoding",
			assertFormat:  true,
			assertContent: true,
			schema:        schemaCombined,
			topic:         "deser-both-flags-invalid-encoding",
			invalidObj: map[string]interface{}{
				"email":       "test@example.com",
				"encodedData": "not-valid-base64!@#",
			},
			expectError: true,
		},
		{
			name:          "Both flags enabled - both invalid",
			assertFormat:  true,
			assertContent: true,
			schema:        schemaCombined,
			topic:         "deser-both-flags-both-invalid",
			invalidObj: map[string]interface{}{
				"email":       "not-an-email",
				"encodedData": "not-valid-base64!@#",
			},
			expectError: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			conf := schemaregistry.NewConfig("mock://")
			client, err := schemaregistry.NewClient(conf)
			serde.MaybeFail("Schema Registry configuration", err)

			// First serialize the data without validation to get serialized bytes
			serConfig := NewSerializerConfig()
			serConfig.EnableValidation = false
			serConfig.AutoRegisterSchemas = false
			serConfig.UseLatestVersion = true
			ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
			serde.MaybeFail("Serializer configuration", err)

			info := schemaregistry.SchemaInfo{
				Schema:     tc.schema,
				SchemaType: "JSON",
			}

			id, err := client.Register(tc.topic+"-value", info, false)
			serde.MaybeFail("Schema registration", err)
			if id <= 0 {
				t.Errorf("Expected valid schema id, found %d", id)
			}

			var obj map[string]interface{}
			if tc.validObj != nil {
				obj = tc.validObj
			} else {
				obj = tc.invalidObj
			}

			bytes, err := ser.Serialize(tc.topic, &obj)
			serde.MaybeFail("serialization", err)

			deserConfig := NewDeserializerConfig()
			deserConfig.EnableValidation = true
			deserConfig.AssertFormat = tc.assertFormat
			deserConfig.AssertContent = tc.assertContent
			deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
			serde.MaybeFail("Deserializer configuration", err)
			deser.Client = ser.Client

			var newobj map[string]interface{}
			err = deser.DeserializeInto(tc.topic, bytes, &newobj)

			if tc.expectError {
				if err == nil {
					t.Errorf("Expected validation error but got none")
				} else if len(tc.errorContains) > 0 {
					foundAny := false
					for _, substring := range tc.errorContains {
						if strings.Contains(err.Error(), substring) {
							foundAny = true
							break
						}
					}
					if !foundAny {
						t.Errorf("Expected error to contain one of %v, found: %s", tc.errorContains, err)
					}
				}
			} else {
				if err != nil {
					t.Errorf("Expected no validation error, found: %s", err)
				}
			}
		})
	}
}

func TestJSONSchemaSerdeWithCELCondition(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-cel",
		Kind: "CONDITION",
		Mode: "WRITE",
		Type: "CEL",
		Expr: "message.StringField == 'hi'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     demoSchema,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := JSONDemoSchema{}
	obj.IntField = 123
	obj.DoubleField = 45.67
	obj.StringField = "hi"
	obj.BoolField = true
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{1, 2})

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	var newobj JSONDemoSchema
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(&newobj, &obj))
}

func TestJSONSchemaSerdeWithCELConditionFail(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-cel",
		Kind: "CONDITION",
		Mode: "WRITE",
		Type: "CEL",
		Expr: "message.StringField != 'hi'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     demoSchema,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := JSONDemoSchema{}
	obj.IntField = 123
	obj.DoubleField = 45.67
	obj.StringField = "hi"
	obj.BoolField = true
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{1, 2})

	_, err = ser.Serialize("topic1", &obj)
	var ruleErr serde.RuleConditionErr
	errors.As(err, &ruleErr)
	serde.MaybeFail("serialization", nil, serde.Expect(encRule, *ruleErr.Rule))
}

func TestJSONSchemaSerdeWithCELFieldTransform(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-cel",
		Kind: "TRANSFORM",
		Mode: "WRITE",
		Type: "CEL_FIELD",
		Expr: "name == 'StringField' ; value + '-suffix'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     demoSchema,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := JSONDemoSchema{}
	obj.IntField = 123
	obj.DoubleField = 45.67
	obj.StringField = "hi"
	obj.BoolField = true
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{1, 2})

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	obj2 := JSONDemoSchema{}
	obj2.IntField = 123
	obj2.DoubleField = 45.67
	obj2.StringField = "hi-suffix"
	obj2.BoolField = true
	obj2.BytesField = base64.StdEncoding.EncodeToString([]byte{1, 2})

	var newobj JSONDemoSchema
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(&newobj, &obj2))
}

func TestJSONSchemaSerdeWithCELFieldTransformWithNullable(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-cel",
		Kind: "TRANSFORM",
		Mode: "WRITE",
		Type: "CEL_FIELD",
		Expr: "name == 'StringField' ; value + '-suffix'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     demoSchemaWithNullable,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := JSONDemoSchema{}
	obj.IntField = 123
	obj.DoubleField = 45.67
	obj.StringField = "hi"
	obj.BoolField = true
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{1, 2})

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	obj2 := JSONDemoSchema{}
	obj2.IntField = 123
	obj2.DoubleField = 45.67
	obj2.StringField = "hi-suffix"
	obj2.BoolField = true
	obj2.BytesField = base64.StdEncoding.EncodeToString([]byte{1, 2})

	var newobj JSONDemoSchema
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(&newobj, &obj2))
}

func TestJSONSchemaSerdeWithCELFieldTransformWithUnionOfRefs(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-cel",
		Kind: "TRANSFORM",
		Mode: "WRITE",
		Type: "CEL_FIELD",
		Expr: "name == 'messageId' ; value + '-suffix'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     messageSchema,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	payload := Payload{}
	payload.MessageID = "12345"
	payload.Timestamp = 12345
	obj := Message{}
	obj.MessageType = "authentication_request"
	obj.Version = "1.0"
	obj.Payload = payload

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	payload2 := Payload{}
	payload2.MessageID = "12345-suffix"
	payload2.Timestamp = 12345
	obj.Payload = payload2

	var newobj Message
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(&newobj, &obj))
}

func TestJSONSchemaSerdeWithCELFieldTransformWithDef(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-cel",
		Kind: "TRANSFORM",
		Mode: "WRITE",
		Type: "CEL_FIELD",
		Tags: []string{"PII"},
		Expr: "value + '-suffix'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     defSchema,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	addr := Address{}
	addr.DoorNumber = 123
	addr.DoorPin = "1234"
	obj := JSONPerson{}
	obj.Name = "bob"
	obj.Address = addr

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	addr2 := Address{}
	addr2.DoorNumber = 123
	addr2.DoorPin = "1234-suffix"
	obj2 := JSONPerson{}
	obj2.Name = "bob-suffix"
	obj2.Address = addr2

	var newobj JSONPerson
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(&newobj, &obj2))
}

func TestJSONSchemaSerdeWithCELFieldTransformAllOf(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-cel",
		Kind: "TRANSFORM",
		Mode: "WRITE",
		Type: "CEL_FIELD",
		Tags: []string{"PII"},
		Expr: "value + '-suffix'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     allOfSchema,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := JSONPinsHolder{Pins: JSONPins{Pin: "P123456789", Npin: "NP00012345678"}}

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	obj2 := JSONPinsHolder{Pins: JSONPins{Pin: "P123456789-suffix", Npin: "NP00012345678-suffix"}}

	var newobj JSONPinsHolder
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(&newobj, &obj2))
}

func TestJSONSchemaSerdeWithCELFieldTransformNestedAnyOf(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-cel",
		Kind: "TRANSFORM",
		Mode: "WRITE",
		Type: "CEL_FIELD",
		Tags: []string{"PII"},
		Expr: "value + '-suffix'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     nestedAnyOfSchema,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := JSONPinsHolder{Pins: JSONPins{Pin: "P123456789", Npin: "NP00012345678"}}

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	obj2 := JSONPinsHolder{Pins: JSONPins{Pin: "P123456789-suffix", Npin: "NP00012345678-suffix"}}

	var newobj JSONPinsHolder
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(&newobj, &obj2))
}

func TestJSONSchemaSerdeWithCELFieldTransformSiblingAnyOf(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-cel",
		Kind: "TRANSFORM",
		Mode: "WRITE",
		Type: "CEL_FIELD",
		Tags: []string{"PII"},
		Expr: "value + '-suffix'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     siblingAnyOfSchema,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := JSONPinsHolder{Pins: JSONPins{Pin: "P123456789", Npin: "NP00012345678"}}

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	obj2 := JSONPinsHolder{Pins: JSONPins{Pin: "P123456789-suffix", Npin: "NP00012345678-suffix"}}

	var newobj JSONPinsHolder
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(&newobj, &obj2))
}

func TestJSONSchemaSerdeWithCELFieldTransformWithSimpleMap(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	serConfig.EnableValidation = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-cel",
		Kind: "TRANSFORM",
		Mode: "WRITE",
		Type: "CEL_FIELD",
		Expr: "name == 'StringField' ; value + '-suffix'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     demoSchema,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := make(map[string]interface{})
	obj["IntField"] = 123
	obj["DoubleField"] = 45.67
	obj["StringField"] = "hi"
	obj["BoolField"] = true
	obj["BytesField"] = base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 1})
	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deserConfig.EnableValidation = true
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	obj2 := JSONDemoSchema{}
	// JSON decoding produces floats
	obj2.IntField = 123.0
	obj2.DoubleField = 45.67
	obj2.StringField = "hi-suffix"
	obj2.BoolField = true
	obj2.BytesField = base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 1})

	var newobj JSONDemoSchema
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(&newobj, &obj2))
}

func TestJSONSchemaSerdeWithCELFieldTransformWithNestedMap(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-cel",
		Kind: "TRANSFORM",
		Mode: "WRITE",
		Type: "CEL_FIELD",
		Expr: "name == 'StringField' ; value + '-suffix'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     demoSchemaNested,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	nested := make(map[string]interface{})
	nested["IntField"] = 123
	nested["DoubleField"] = 45.67
	nested["StringField"] = "hi"
	nested["BoolField"] = true
	nested["BytesField"] = base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 1})
	obj := make(map[string]interface{})
	obj["OtherField"] = nested

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deser, err := NewDeserializer(client, serde.ValueSerde, NewDeserializerConfig())
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	nested2 := JSONDemoSchema{}
	// JSON decoding produces floats
	nested2.IntField = 123.0
	nested2.DoubleField = 45.67
	nested2.StringField = "hi-suffix"
	nested2.BoolField = true
	nested2.BytesField = base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 1})
	obj2 := JSONNestedTestRecord{nested2}

	var newobj JSONNestedTestRecord
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(&newobj, &obj2))
}

func TestJSONSchemaSerdeWithCELFieldTransformComplex(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-cel",
		Kind: "TRANSFORM",
		Mode: "WRITE",
		Type: "CEL_FIELD",
		Expr: "typeName == 'STRING' ; value + '-suffix'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     complexSchema,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	str := "bye"
	obj := JSONComplexSchema{}
	obj.ArrayField = []string{"hello"}
	obj.ObjectField = NestedSchema{StringField: "world"}
	obj.UnionField = &str

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	str2 := "bye-suffix"
	obj2 := JSONComplexSchema{}
	obj2.ArrayField = []string{"hello-suffix"}
	obj2.ObjectField = NestedSchema{StringField: "world-suffix"}
	obj2.UnionField = &str2

	var newobj JSONComplexSchema
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(&newobj, &obj2))
}

func TestJSONSchemaSerdeWithCELFieldTransformComplexWithNil(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-cel",
		Kind: "TRANSFORM",
		Mode: "WRITE",
		Type: "CEL_FIELD",
		Expr: "typeName == 'STRING' ; value + '-suffix'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     complexSchema,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := JSONComplexSchema{}
	obj.ArrayField = []string{"hello"}
	obj.ObjectField = NestedSchema{StringField: "world"}
	obj.UnionField = nil

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	obj2 := JSONComplexSchema{}
	obj2.ArrayField = []string{"hello-suffix"}
	obj2.ObjectField = NestedSchema{StringField: "world-suffix"}
	obj2.UnionField = nil

	var newobj JSONComplexSchema
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(&newobj, &obj2))
}

func TestJSONSchemaSerdeWithCELFieldCondition(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-cel",
		Kind: "CONDITION",
		Mode: "WRITE",
		Type: "CEL_FIELD",
		Expr: "name == 'StringField' ; value == 'hi'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     demoSchema,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := JSONDemoSchema{}
	obj.IntField = 123
	obj.DoubleField = 45.67
	obj.StringField = "hi"
	obj.BoolField = true
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{1, 2})

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	var newobj JSONDemoSchema
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(&newobj, &obj))
}

func TestJSONSchemaSerdeWithCELFieldConditionFail(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-cel",
		Kind: "CONDITION",
		Mode: "WRITE",
		Type: "CEL_FIELD",
		Expr: "name == 'StringField' ; value == 'bye'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     demoSchema,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := JSONDemoSchema{}
	obj.IntField = 123
	obj.DoubleField = 45.67
	obj.StringField = "hi"
	obj.BoolField = true
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{1, 2})

	_, err = ser.Serialize("topic1", &obj)
	var ruleErr serde.RuleConditionErr
	errors.As(err, &ruleErr)
	serde.MaybeFail("serialization", nil, serde.Expect(ruleErr, serde.RuleConditionErr{Rule: &encRule}))
}

func TestJSONSchemaSerdeEncryptionWithSimpleMap(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	serConfig.RuleConfig = map[string]string{
		"secret": "mysecret",
	}
	serConfig.EnableValidation = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-encrypt",
		Kind: "TRANSFORM",
		Mode: "WRITEREAD",
		Type: "ENCRYPT",
		Tags: []string{"PII"},
		Params: map[string]string{
			"encrypt.kek.name":   "kek1",
			"encrypt.kms.type":   "local-kms",
			"encrypt.kms.key.id": "mykey",
		},
		OnFailure: "ERROR,NONE",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     demoSchema,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := make(map[string]interface{})
	obj["IntField"] = 123
	obj["DoubleField"] = 45.67
	obj["StringField"] = "hi"
	obj["BoolField"] = true
	obj["BytesField"] = base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 1})

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	// Reset encrypted field
	obj["StringField"] = "hi"
	obj["BytesField"] = base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 1})

	// JSON decoding produces floats
	obj["IntField"] = 123.0

	deserConfig := NewDeserializerConfig()
	deserConfig.RuleConfig = map[string]string{
		"secret": "mysecret",
	}
	deserConfig.EnableValidation = true
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	var newobj map[string]interface{}
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj, obj))
}

func TestJSONSchemaSerdeEncryption(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	serConfig.RuleConfig = map[string]string{
		"secret": "mysecret",
	}
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-encrypt",
		Kind: "TRANSFORM",
		Mode: "WRITEREAD",
		Type: "ENCRYPT",
		Tags: []string{"PII"},
		Params: map[string]string{
			"encrypt.kek.name":   "kek1",
			"encrypt.kms.type":   "local-kms",
			"encrypt.kms.key.id": "mykey",
		},
		OnFailure: "ERROR,NONE",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     demoSchema,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := JSONDemoSchema{}
	obj.IntField = 123
	obj.DoubleField = 45.67
	obj.StringField = "hi"
	obj.BoolField = true
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{1, 2})

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	// Reset encrypted field
	obj.StringField = "hi"
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{1, 2})

	deserConfig := NewDeserializerConfig()
	deserConfig.RuleConfig = map[string]string{
		"secret": "mysecret",
	}
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	var newobj JSONDemoSchema
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(&newobj, &obj))
}

func TestJSONSchemaSerdePayloadEncryption(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	serConfig.RuleConfig = map[string]string{
		"secret": "mysecret",
	}
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-encrypt",
		Kind: "TRANSFORM",
		Mode: "WRITEREAD",
		Type: "ENCRYPT_PAYLOAD",
		Params: map[string]string{
			"encrypt.kek.name":   "kek1",
			"encrypt.kms.type":   "local-kms",
			"encrypt.kms.key.id": "mykey",
		},
		OnFailure: "ERROR,NONE",
	}
	ruleSet := schemaregistry.RuleSet{
		EncodingRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     demoSchema,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := JSONDemoSchema{}
	obj.IntField = 123
	obj.DoubleField = 45.67
	obj.StringField = "hi"
	obj.BoolField = true
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{1, 2})

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deserConfig.RuleConfig = map[string]string{
		"secret": "mysecret",
	}
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	var newobj JSONDemoSchema
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(&newobj, &obj))
}

func TestJSONSchemaSerdeEncryptionWithUnion(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	serConfig.RuleConfig = map[string]string{
		"secret": "mysecret",
	}
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	encRule := schemaregistry.Rule{
		Name: "test-encrypt",
		Kind: "TRANSFORM",
		Mode: "WRITEREAD",
		Type: "ENCRYPT",
		Tags: []string{"PII"},
		Params: map[string]string{
			"encrypt.kek.name":   "kek1",
			"encrypt.kms.type":   "local-kms",
			"encrypt.kms.key.id": "mykey",
		},
		OnFailure: "ERROR,NONE",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     demoSchemaWithUnion,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := JSONDemoSchema{}
	obj.IntField = 123
	obj.DoubleField = 45.67
	obj.StringField = "hi"
	obj.BoolField = true
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{1, 2})

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	// Reset encrypted field
	obj.StringField = "hi"
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{1, 2})

	deserConfig := NewDeserializerConfig()
	deserConfig.RuleConfig = map[string]string{
		"secret": "mysecret",
	}
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	var newobj JSONDemoSchema
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(&newobj, &obj))
}

func TestJSONSchemaSerdeEncryptionWithReferences(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	serConfig.RuleConfig = map[string]string{
		"secret": "mysecret",
	}
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	info := schemaregistry.SchemaInfo{
		Schema:     demoSchema,
		SchemaType: "JSON",
	}

	id, err := client.Register("demo-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	encRule := schemaregistry.Rule{
		Name: "test-encrypt",
		Kind: "TRANSFORM",
		Mode: "WRITEREAD",
		Type: "ENCRYPT",
		Tags: []string{"PII"},
		Params: map[string]string{
			"encrypt.kek.name":   "kek1",
			"encrypt.kms.type":   "local-kms",
			"encrypt.kms.key.id": "mykey",
		},
		OnFailure: "ERROR,NONE",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info = schemaregistry.SchemaInfo{
		Schema:     rootSchema,
		SchemaType: "JSON",
		References: []schemaregistry.Reference{
			{
				Name:    "DemoSchema",
				Subject: "demo-value",
				Version: 1,
			},
		},
		RuleSet: &ruleSet,
	}

	id, err = client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	nested := JSONDemoSchema{}
	nested.IntField = 123
	nested.DoubleField = 45.67
	nested.StringField = "hi"
	nested.BoolField = true
	nested.BytesField = base64.StdEncoding.EncodeToString([]byte{1, 2})
	obj := JSONNestedTestRecord{}
	obj.OtherField = nested

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	// Reset encrypted field
	obj.OtherField.StringField = "hi"
	obj.OtherField.BytesField = base64.StdEncoding.EncodeToString([]byte{1, 2})

	deserConfig := NewDeserializerConfig()
	deserConfig.RuleConfig = map[string]string{
		"secret": "mysecret",
	}
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	var newobj JSONNestedTestRecord
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(&newobj, &obj))
}

func TestJSONSchemaSerdeJSONataFullyCompatible(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	rule1To2 := "$merge([$sift($, function($v, $k) {$k != 'size'}), {'height': $.'size'}])"
	rule2To1 := "$merge([$sift($, function($v, $k) {$k != 'height'}), {'size': $.'height'}])"
	rule2To3 := "$merge([$sift($, function($v, $k) {$k != 'height'}), {'length': $.'height'}])"
	rule3To2 := "$merge([$sift($, function($v, $k) {$k != 'length'}), {'height': $.'length'}])"

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	widget := OldWidget{
		Name:    "alice",
		Size:    123,
		Version: 1,
	}

	info := schemaregistry.SchemaInfo{
		Schema:     widgetSchema,
		SchemaType: "JSON",
		References: nil,
		Metadata: &schemaregistry.Metadata{
			Tags:       nil,
			Properties: map[string]string{"application.version": "v1"},
			Sensitive:  nil,
		},
		RuleSet: nil,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	newWidget := NewWidget{
		Name:    "alice",
		Height:  123,
		Version: 1,
	}

	info = schemaregistry.SchemaInfo{
		Schema:     newWidgetSchema,
		SchemaType: "JSON",
		References: nil,
		Metadata: &schemaregistry.Metadata{
			Tags:       nil,
			Properties: map[string]string{"application.version": "v2"},
			Sensitive:  nil,
		},
		RuleSet: &schemaregistry.RuleSet{
			MigrationRules: []schemaregistry.Rule{
				{
					Name:      "myRule1",
					Doc:       "",
					Kind:      "TRANSFORM",
					Mode:      "UPGRADE",
					Type:      "JSONATA",
					Tags:      nil,
					Params:    nil,
					Expr:      rule1To2,
					OnSuccess: "",
					OnFailure: "",
					Disabled:  false,
				},
				{
					Name:      "myRule2",
					Doc:       "",
					Kind:      "TRANSFORM",
					Mode:      "DOWNGRADE",
					Type:      "JSONATA",
					Tags:      nil,
					Params:    nil,
					Expr:      rule2To1,
					OnSuccess: "",
					OnFailure: "",
					Disabled:  false,
				},
			},
			DomainRules: nil,
		},
	}

	id, err = client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	newerWidget := NewerWidget{
		Name:    "alice",
		Length:  123,
		Version: 1,
	}

	info = schemaregistry.SchemaInfo{
		Schema:     newerWidgetSchema,
		SchemaType: "JSON",
		References: nil,
		Metadata: &schemaregistry.Metadata{
			Tags:       nil,
			Properties: map[string]string{"application.version": "v3"},
			Sensitive:  nil,
		},
		RuleSet: &schemaregistry.RuleSet{
			MigrationRules: []schemaregistry.Rule{
				{
					Name:      "myRule1",
					Doc:       "",
					Kind:      "TRANSFORM",
					Mode:      "UPGRADE",
					Type:      "JSONATA",
					Tags:      nil,
					Params:    nil,
					Expr:      rule2To3,
					OnSuccess: "",
					OnFailure: "",
					Disabled:  false,
				},
				{
					Name:      "myRule2",
					Doc:       "",
					Kind:      "TRANSFORM",
					Mode:      "DOWNGRADE",
					Type:      "JSONATA",
					Tags:      nil,
					Params:    nil,
					Expr:      rule3To2,
					OnSuccess: "",
					OnFailure: "",
					Disabled:  false,
				},
			},
			DomainRules: nil,
		},
	}

	id, err = client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	serConfig1 := NewSerializerConfig()
	serConfig1.AutoRegisterSchemas = false
	serConfig1.UseLatestVersion = false
	serConfig1.UseLatestWithMetadata = map[string]string{
		"application.version": "v1",
	}

	ser1, err := NewSerializer(client, serde.ValueSerde, serConfig1)
	serde.MaybeFail("Serializer configuration", err)

	bytes, err := ser1.Serialize("topic1", &widget)
	serde.MaybeFail("serialization", err)

	deserializeWithAllVersions(client, ser1, bytes, widget, newWidget, newerWidget)

	serConfig2 := NewSerializerConfig()
	serConfig2.AutoRegisterSchemas = false
	serConfig2.UseLatestVersion = false
	serConfig2.UseLatestWithMetadata = map[string]string{
		"application.version": "v2",
	}

	ser2, err := NewSerializer(client, serde.ValueSerde, serConfig2)
	serde.MaybeFail("Serializer configuration", err)

	bytes, err = ser2.Serialize("topic1", &newWidget)
	serde.MaybeFail("serialization", err)

	deserializeWithAllVersions(client, ser2, bytes, widget, newWidget, newerWidget)

	serConfig3 := NewSerializerConfig()
	serConfig3.AutoRegisterSchemas = false
	serConfig3.UseLatestVersion = false
	serConfig3.UseLatestWithMetadata = map[string]string{
		"application.version": "v3",
	}

	ser3, err := NewSerializer(client, serde.ValueSerde, serConfig3)
	serde.MaybeFail("Serializer configuration", err)

	bytes, err = ser3.Serialize("topic1", &newerWidget)
	serde.MaybeFail("serialization", err)

	deserializeWithAllVersions(client, ser3, bytes, widget, newWidget, newerWidget)
}

func deserializeWithAllVersions(client schemaregistry.Client, ser *Serializer,
	bytes []byte, widget OldWidget, newWidget NewWidget, newerWidget NewerWidget) {
	deserConfig1 := NewDeserializerConfig()
	deserConfig1.UseLatestWithMetadata = map[string]string{
		"application.version": "v1",
	}

	deser1, err := NewDeserializer(client, serde.ValueSerde, deserConfig1)
	serde.MaybeFail("Deserializer configuration", err)
	deser1.Client = ser.Client
	deser1.MessageFactory = testMessageFactory1

	newobj, err := deser1.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj, &widget))

	deserConfig2 := NewDeserializerConfig()
	deserConfig2.UseLatestWithMetadata = map[string]string{
		"application.version": "v2",
	}

	deser2, err := NewDeserializer(client, serde.ValueSerde, deserConfig2)
	serde.MaybeFail("Deserializer configuration", err)
	deser2.Client = ser.Client
	deser2.MessageFactory = testMessageFactory2

	newobj, err = deser2.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj, &newWidget))

	deserConfig3 := NewDeserializerConfig()
	deserConfig3.UseLatestWithMetadata = map[string]string{
		"application.version": "v3",
	}

	deser3, err := NewDeserializer(client, serde.ValueSerde, deserConfig3)
	serde.MaybeFail("Deserializer configuration", err)
	deser3.Client = ser.Client
	deser3.MessageFactory = testMessageFactory3

	newobj, err = deser3.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj, &newerWidget))
}

type DifferentJSONDemoSchema struct {
	IntField int32 `json:"IntField"`

	ExtraStringField string `json:"ExtraStringField"`

	DoubleField float64 `json:"DoubleField"`

	StringField string `json:"StringField"`

	BoolFieldThatsActuallyString string `json:"BoolField"`

	BytesField string `json:"BytesField"`
}

type JSONDemoSchema struct {
	IntField int32 `json:"IntField"`

	DoubleField float64 `json:"DoubleField"`

	StringField string `json:"StringField"`

	BoolField bool `json:"BoolField"`

	BytesField string `json:"BytesField"`
}

type JSONComplexSchema struct {
	ArrayField []string `json:"ArrayField"`

	ObjectField NestedSchema `json:"ObjectField"`

	UnionField *string `json:"UnionField"`
}

type NestedSchema struct {
	StringField string `json:"StringField"`
}

type JSONNestedTestRecord struct {
	OtherField JSONDemoSchema
}

type JSONLinkedList struct {
	Value int32
	Next  *JSONLinkedList
}

type OldWidget struct {
	Name string `json:"name"`

	Size int `json:"size"`

	Version int `json:"version"`
}

type NewWidget struct {
	Name string `json:"name"`

	Height int `json:"height"`

	Version int `json:"version"`
}

type NewerWidget struct {
	Name string `json:"name"`

	Length int `json:"length"`

	Version int `json:"version"`
}

type PairA struct {
	A string `json:"a"`
}

type PairAB struct {
	A string `json:"a"`

	B int `json:"b"`
}

type Address struct {
	DoorNumber int `json:"doornumber"`

	DoorPin string `json:"doorpin"`
}

type JSONPerson struct {
	Name string `json:"name"`

	Address Address `json:"address"`
}

type JSONPins struct {
	Pin string `json:"pin"`

	Npin string `json:"npin"`
}

type JSONPinsHolder struct {
	Pins JSONPins `json:"pins"`
}

type Message struct {
	MessageType string `json:"messageType"`

	Version string `json:"version"`

	Payload Payload `json:"payload"`
}

type Payload struct {
	MessageID string `json:"messageId"`

	Timestamp int `json:"timestamp"`
}

func testMessageFactory(subject string, name string) (interface{}, error) {
	return &JSONDemoSchema{}, nil
}

func TestJSONSchemaSerdeWithAssociatedNameStrategy(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	// Register schema with a custom subject name
	info := schemaregistry.SchemaInfo{
		Schema:     demoSchema,
		SchemaType: "JSON",
	}

	id, err := client.Register("my-custom-subject", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	// Create association between topic1 and my-custom-subject
	assocRequest := schemaregistry.AssociationCreateOrUpdateRequest{
		ResourceName:      "topic1",
		ResourceNamespace: "-",
		ResourceID:        "lkc-123:topic1",
		ResourceType:      "topic",
		Associations: []schemaregistry.AssociationCreateOrUpdateInfo{
			{
				Subject:         "my-custom-subject",
				AssociationType: "value",
			},
		},
	}
	_, err = client.CreateAssociation(assocRequest)
	serde.MaybeFail("Association creation", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	serConfig.SubjectNameStrategyType = serde.AssociatedNameStrategyType
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	obj := JSONDemoSchema{}
	obj.IntField = 123
	obj.DoubleField = 45.67
	obj.StringField = "hi"
	obj.BoolField = true
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 1})
	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deserConfig.SubjectNameStrategyType = serde.AssociatedNameStrategyType
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client
	deser.MessageFactory = testMessageFactory

	var newobj JSONDemoSchema
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization into", err, serde.Expect(newobj, obj))

	msg, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(msg, &obj))
}

func TestJSONSchemaSerdeWithAssociatedNameStrategyFallbackToTopic(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	// Register schema with topic name strategy (no association)
	info := schemaregistry.SchemaInfo{
		Schema:     demoSchema,
		SchemaType: "JSON",
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	// No association created - should fall back to TopicNameStrategy

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	serConfig.SubjectNameStrategyType = serde.AssociatedNameStrategyType
	// Default fallback is TOPIC
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	obj := JSONDemoSchema{}
	obj.IntField = 123
	obj.DoubleField = 45.67
	obj.StringField = "hi"
	obj.BoolField = true
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 1})
	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deser, err := NewDeserializer(client, serde.ValueSerde, NewDeserializerConfig())
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client
	deser.MessageFactory = testMessageFactory

	msg, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(msg, &obj))
}

func TestJSONSchemaSerdeWithAssociatedNameStrategyFallbackNone(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	// Register schema with some subject (but no association will be created)
	info := schemaregistry.SchemaInfo{
		Schema:     demoSchema,
		SchemaType: "JSON",
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	// No association created, and fallback is NONE - should error

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	serConfig.SubjectNameStrategyType = serde.AssociatedNameStrategyType
	serConfig.SubjectNameStrategyConfig = map[string]string{
		serde.FallbackTypeConfig: "NONE",
	}
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	obj := JSONDemoSchema{}
	obj.IntField = 123
	obj.DoubleField = 45.67
	obj.StringField = "hi"
	obj.BoolField = true
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 1})
	_, err = ser.Serialize("topic1", &obj)
	if err == nil {
		t.Errorf("Expected error when no association found and fallback is NONE")
	}
}

func TestJSONSchemaSerdeWithAssociatedNameStrategyWithKafkaClusterID(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	// Register schema with a custom subject name
	info := schemaregistry.SchemaInfo{
		Schema:     demoSchema,
		SchemaType: "JSON",
	}

	id, err := client.Register("my-custom-subject", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	// Create association with specific namespace (kafka cluster id)
	assocRequest := schemaregistry.AssociationCreateOrUpdateRequest{
		ResourceName:      "topic1",
		ResourceNamespace: "lkc-my-cluster",
		ResourceID:        "lkc-my-cluster:topic1",
		ResourceType:      "topic",
		Associations: []schemaregistry.AssociationCreateOrUpdateInfo{
			{
				Subject:         "my-custom-subject",
				AssociationType: "value",
			},
		},
	}
	_, err = client.CreateAssociation(assocRequest)
	serde.MaybeFail("Association creation", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	serConfig.SubjectNameStrategyType = serde.AssociatedNameStrategyType
	serConfig.SubjectNameStrategyConfig = map[string]string{
		serde.KafkaClusterIDConfig: "lkc-my-cluster",
	}
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	obj := JSONDemoSchema{}
	obj.IntField = 123
	obj.DoubleField = 45.67
	obj.StringField = "hi"
	obj.BoolField = true
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 1})
	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deserConfig.SubjectNameStrategyType = serde.AssociatedNameStrategyType
	deserConfig.SubjectNameStrategyConfig = map[string]string{
		serde.KafkaClusterIDConfig: "lkc-my-cluster",
	}
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client
	deser.MessageFactory = testMessageFactory

	msg, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(msg, &obj))
}

func TestJSONSchemaSerdeWithAssociatedNameStrategyCaching(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	// Register schema with a custom subject name
	info := schemaregistry.SchemaInfo{
		Schema:     demoSchema,
		SchemaType: "JSON",
	}

	id, err := client.Register("my-cached-subject", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	// Create association
	assocRequest := schemaregistry.AssociationCreateOrUpdateRequest{
		ResourceName:      "topic1",
		ResourceNamespace: "-",
		ResourceID:        "lkc-123:topic1",
		ResourceType:      "topic",
		Associations: []schemaregistry.AssociationCreateOrUpdateInfo{
			{
				Subject:         "my-cached-subject",
				AssociationType: "value",
			},
		},
	}
	_, err = client.CreateAssociation(assocRequest)
	serde.MaybeFail("Association creation", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	serConfig.SubjectNameStrategyType = serde.AssociatedNameStrategyType
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	obj := JSONDemoSchema{}
	obj.IntField = 123
	obj.DoubleField = 45.67
	obj.StringField = "hi"
	obj.BoolField = true
	obj.BytesField = base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 1})

	deserConfig := NewDeserializerConfig()
	deserConfig.SubjectNameStrategyType = serde.AssociatedNameStrategyType
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client
	deser.MessageFactory = testMessageFactory

	// Serialize multiple times - should use cache after first call
	for i := 0; i < 5; i++ {
		bytes, err := ser.Serialize("topic1", &obj)
		serde.MaybeFail("serialization", err)

		msg, err := deser.Deserialize("topic1", bytes)
		serde.MaybeFail("deserialization", err, serde.Expect(msg, &obj))
	}
}

func TestJSONSchemaSerdeWithBackwardCompatibleFieldRemoval(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	obj := PairAB{
		A: "x",
		B: 42,
	}

	info := schemaregistry.SchemaInfo{
		Schema:     pairABSchema,
		SchemaType: "JSON",
		Metadata: &schemaregistry.Metadata{
			Properties: map[string]string{"application.version": "v1"},
		},
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	info = schemaregistry.SchemaInfo{
		Schema:     pairASchema,
		SchemaType: "JSON",
		Metadata: &schemaregistry.Metadata{
			Properties: map[string]string{"application.version": "v2"},
		},
	}

	id, err = client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = false
	serConfig.UseLatestWithMetadata = map[string]string{
		"application.version": "v1",
	}

	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deserConfig.EnableValidation = true
	deserConfig.UseLatestWithMetadata = map[string]string{
		"application.version": "v2",
	}

	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client
	deser.MessageFactory = testMessageFactoryPairA

	newobj, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj, &PairA{A: "x"}))
}

// encryptJSON serializes message under an ENCRYPT rule for tag (none if empty), returning the
// payload and a deserializer that reads it back.
func encryptJSON(t *testing.T, schema string, tag string, message string) ([]byte, *Deserializer, error) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var obj interface{}
	serde.MaybeFail("message", json.Unmarshal([]byte(message), &obj))
	return encryptJSONValue(t, schema, tag, obj)
}

// encryptJSONValue is encryptJSON for a Go value rather than JSON text.
func encryptJSONValue(t *testing.T, schema string, tag string, obj interface{}) ([]byte, *Deserializer, error) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	serConfig.RuleConfig = map[string]string{
		"secret": "mysecret",
	}
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	var tags []string
	if tag != "" {
		tags = []string{tag}
	}
	encRule := schemaregistry.Rule{
		Name: "test-encrypt",
		Kind: "TRANSFORM",
		Mode: "WRITEREAD",
		Type: "ENCRYPT",
		Tags: tags,
		Params: map[string]string{
			"encrypt.kek.name":   "kek1",
			"encrypt.kms.type":   "local-kms",
			"encrypt.kms.key.id": "mykey",
		},
		OnFailure: "ERROR,NONE",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     schema,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	payload, err := ser.Serialize("topic1", &obj)

	deserConfig := NewDeserializerConfig()
	deserConfig.RuleConfig = map[string]string{
		"secret": "mysecret",
	}
	deser, err2 := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err2)
	deser.Client = ser.Client
	return payload, deser, err
}

func variantSchema(profileSchema string) string {
	return `{"type": "object", "properties": {"id": {"type": "string"}, "profile": ` +
		profileSchema + `}}`
}

func assertAnyNotSupported(t *testing.T, err error) {
	t.Helper()
	assertTypeNotSupported(t, err, "ANY")
}

func assertVariantEncryptionRejected(t *testing.T, profileSchema string, profile string) {
	t.Helper()
	_, _, err := encryptJSON(t, variantSchema(profileSchema), "PII",
		`{"id": "1", "profile": `+profile+`}`)
	assertAnyNotSupported(t, err)
}

// assertEncryptedRoundTrip checks that plaintext is not written and that message reads back.
func assertEncryptedRoundTrip(t *testing.T, schema string, tag string, message string,
	plaintext string) {
	t.Helper()
	payload, deser, err := encryptJSON(t, schema, tag, message)
	serde.MaybeFail("serialization", err)
	if plaintext != "" && strings.Contains(string(payload), plaintext) {
		t.Errorf("written in plaintext: found %q", plaintext)
	}
	var expected map[string]interface{}
	serde.MaybeFail("message", json.Unmarshal([]byte(message), &expected))
	var newobj map[string]interface{}
	err = deser.DeserializeInto("topic1", payload, &newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj, expected))
}

func TestJSONSchemaSerdeEncryptionVariant(t *testing.T) {
	schema := `{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "properties": {
    "payload": {
      "confluent:tags": ["PII"]
    }
  },
  "title": "Doc",
  "type": "object"
}`
	_, _, err := encryptJSON(t, schema, "PII", `{"payload": {"name": "alice"}}`)
	assertAnyNotSupported(t, err)
}

// The nullable shape Flink emits for VARIANT.
func TestJSONSchemaSerdeEncryptionNullableVariant(t *testing.T) {
	schema := `{"anyOf": [{"type": "null"}, {}], "confluent:tags": ["PII"]}`
	for _, profile := range []string{`{"ssn": "123-45-6789"}`, `"123-45-6789"`, `42`, `[1]`} {
		assertVariantEncryptionRejected(t, schema, profile)
	}
}

// A {} property whose own tags miss the rule takes the enclosing object's tags.
func TestJSONSchemaSerdeEncryptionVariantInTaggedObject(t *testing.T) {
	assertVariantEncryptionRejected(t,
		`{"type": "object", "confluent:tags": ["PII"], "properties": `+
			`{"name": {"type": "string"}, "extra": {}}}`,
		`{"name": "bob", "extra": {"ssn": "123-45-6789"}}`)
}

func TestJSONSchemaSerdeEncryptionVariantInTaggedArray(t *testing.T) {
	assertVariantEncryptionRejected(t,
		`{"type": "array", "confluent:tags": ["PII"], "items": {}}`,
		`[{"ssn": "123-45-6789"}]`)
}

func TestJSONSchemaSerdeEncryptionVariantInCombined(t *testing.T) {
	assertVariantEncryptionRejected(t,
		`{"anyOf": [{}, {"type": "string"}], "confluent:tags": ["PII"]}`,
		`{"ssn": "123-45-6789"}`)
}

// Neither conjunct gives a type, so the field is still a variant.
func TestJSONSchemaSerdeEncryptionVariantAllOfNotNull(t *testing.T) {
	assertVariantEncryptionRejected(t,
		`{"allOf": [{}, {"not": {"type": "null"}}], "confluent:tags": ["PII"]}`,
		`{"ssn": "123-45-6789"}`)
}

func TestJSONSchemaSerdeEncryptionVariantNullAllowed(t *testing.T) {
	assertEncryptedRoundTrip(t, variantSchema(`{"confluent:tags": ["PII"]}`), "PII",
		`{"id": "1", "profile": null}`, "")
}

func TestJSONSchemaSerdeEncryptionVariantWithOtherTagAllowed(t *testing.T) {
	assertEncryptedRoundTrip(t, variantSchema(`{"confluent:tags": ["PII"]}`), "PII2",
		`{"id": "1", "profile": {"ssn": "123-45-6789"}}`, "")
}

func TestJSONSchemaSerdeEncryptionEmptyConjunct(t *testing.T) {
	assertEncryptedRoundTrip(t,
		variantSchema(`{"allOf": [{}, {"type": "string"}], "confluent:tags": ["PII"]}`), "PII",
		`{"id": "1", "profile": "secret"}`, "secret")
}

func TestJSONSchemaSerdeEncryptionEmptyConjunctByReference(t *testing.T) {
	schema := `{"type": "object", "definitions": {"Any": {}}, ` +
		`"properties": {"id": {"type": "string"}, "profile": ` +
		`{"allOf": [{"$ref": "#/definitions/Any"}, {"type": "string"}], ` +
		`"confluent:tags": ["PII"]}}}`
	assertEncryptedRoundTrip(t, schema, "PII", `{"id": "1", "profile": "secret"}`, "secret")
}

// An untyped schema with a string keyword types a string value as a string.
func TestJSONSchemaSerdeEncryptionUntypedMinLength(t *testing.T) {
	assertProfileEncryptedOnce(t, `{"minLength": 3, "confluent:tags": ["PII"]}`)
}

// Any other value stays untyped and is rejected.
func TestJSONSchemaSerdeEncryptionUntypedMinLengthNonString(t *testing.T) {
	for _, profile := range []string{`{"ssn": "secret"}`, `42`, `["secret"]`} {
		assertVariantEncryptionRejected(t, `{"minLength": 3, "confluent:tags": ["PII"]}`, profile)
	}
}

func TestJSONSchemaSerdeEncryptionUntypedFormat(t *testing.T) {
	assertProfileEncryptedOnce(t, `{"format": "email", "confluent:tags": ["PII"]}`)
}

func TestJSONSchemaSerdeEncryptionUntypedFormatNumber(t *testing.T) {
	assertVariantEncryptionRejected(t, `{"format": "email", "confluent:tags": ["PII"]}`, `42`)
}

func TestJSONSchemaSerdeEncryptionUntypedPattern(t *testing.T) {
	assertProfileEncryptedOnce(t, `{"pattern": "^s", "confluent:tags": ["PII"]}`)
}

func TestJSONSchemaSerdeEncryptionUntypedMaxLength(t *testing.T) {
	assertProfileEncryptedOnce(t, `{"maxLength": 10, "confluent:tags": ["PII"]}`)
}

// A string keyword counts alongside keywords of other types.
func TestJSONSchemaSerdeEncryptionUntypedMinLengthAndMinimum(t *testing.T) {
	assertProfileEncryptedOnce(t, `{"minLength": 3, "minimum": 1, "confluent:tags": ["PII"]}`)
}

func TestJSONSchemaSerdeEncryptionUntypedMinLengthAndMinimumNumber(t *testing.T) {
	assertVariantEncryptionRejected(t,
		`{"minLength": 3, "minimum": 1, "confluent:tags": ["PII"]}`, `42`)
}

// No string keyword, so even a string stays untyped.
func TestJSONSchemaSerdeEncryptionUntypedMinItemsString(t *testing.T) {
	assertVariantEncryptionRejected(t, `{"minItems": 1, "confluent:tags": ["PII"]}`, `"secret"`)
}

// The untyped conjunct is skipped, so the string is encrypted once, not twice.
func TestJSONSchemaSerdeEncryptionUntypedConjunctEncryptsOnce(t *testing.T) {
	assertProfileEncryptedOnce(t,
		`{"allOf": [{"minLength": 3}, {"type": "string"}], "confluent:tags": ["PII"]}`)
}

// assertProfileEncryptedOnce writes the string "secret" to a field of the given schema, and
// checks it round-trips, is not in the payload, and has the length of one encryption.
func assertProfileEncryptedOnce(t *testing.T, profileSchema string) {
	t.Helper()
	message := `{"id": "1", "profile": "secret"}`
	assertEncryptedRoundTrip(t, variantSchema(profileSchema), "PII", message, "secret")
	once := encryptedProfile(t, `{"type": "string", "confluent:tags": ["PII"]}`, message)
	if got := encryptedProfile(t, profileSchema, message); len(got) != len(once) {
		t.Errorf("expected one encryption: ciphertext %q, one encryption %q", got, once)
	}
}

func encryptedProfile(t *testing.T, profileSchema string, message string) string {
	t.Helper()
	payload, _, err := encryptJSON(t, variantSchema(profileSchema), "PII", message)
	serde.MaybeFail("serialization", err)
	var doc map[string]interface{}
	serde.MaybeFail("payload", json.Unmarshal(payload[5:], &doc))
	profile, _ := doc["profile"].(string)
	return profile
}

func TestJSONSchemaSerdeEncryptionUntypedMinItems(t *testing.T) {
	assertVariantEncryptionRejected(t, `{"minItems": 1, "confluent:tags": ["PII"]}`,
		`["123-45-6789"]`)
}

// A typeless schema with properties is walked as a record: its tagged property is encrypted.
func TestJSONSchemaSerdeEncryptionTypelessContainer(t *testing.T) {
	assertEncryptedRoundTrip(t,
		variantSchema(`{"properties": {"name": {"type": "string", "confluent:tags": ["PII"]}}}`),
		"PII", `{"id": "1", "profile": {"name": "123-45-6789"}}`, "123-45-6789")
}

func TestJSONSchemaSerdeEncryptionUntypedConjunct(t *testing.T) {
	assertEncryptedRoundTrip(t,
		variantSchema(`{"allOf": [{"minLength": 3}, {"type": "string"}], "confluent:tags": ["PII"]}`),
		"PII", `{"id": "1", "profile": "123-45-6789"}`, "123-45-6789")
}

// An untagged ENCRYPT rule reaches a {} field and rejects it.
func TestJSONSchemaSerdeEncryptionVariantUntaggedRule(t *testing.T) {
	_, _, err := encryptJSON(t, variantSchema(`{}`), "",
		`{"id": "1", "profile": {"ssn": "123-45-6789"}}`)
	assertAnyNotSupported(t, err)
}

// An untagged CEL_FIELD rule transforms the string and skips the {} field, which would fail
// the expression if it were evaluated.
func TestJSONSchemaSerdeCELFieldUntaggedSkipsVariant(t *testing.T) {
	assertSuffixedByUntaggedCELField(t, variantSchema(`{}`))
}

// The same for a free-form object, which is handed over whole and skipped.
func TestJSONSchemaSerdeCELFieldUntaggedSkipsFreeFormObject(t *testing.T) {
	assertSuffixedByUntaggedCELField(t, variantSchema(`{"type": "object"}`))
}

// assertSuffixedByUntaggedCELField writes {"id": "1", "profile": {...}} under an untagged
// CEL_FIELD rule appending a suffix, and checks only the id is changed.
func assertSuffixedByUntaggedCELField(t *testing.T, schema string) {
	newobj := celFieldJSON(t, schema, nil, "value + '-suffix'",
		`{"id": "1", "profile": {"ssn": "123-45-6789"}}`)
	var expected map[string]interface{}
	serde.MaybeFail("message", json.Unmarshal(
		[]byte(`{"id": "1-suffix", "profile": {"ssn": "123-45-6789"}}`), &expected))
	serde.MaybeFail("round trip", nil, serde.Expect(newobj, expected))
}

// A tagged CEL_FIELD rule sees a string under an untyped string-keyword schema as a string.
func TestJSONSchemaSerdeCELFieldUntypedMinLengthString(t *testing.T) {
	newobj := celFieldJSON(t, variantSchema(`{"minLength": 3, "confluent:tags": ["PII"]}`),
		[]string{"PII"}, "value + '-x'", `{"id": "1", "profile": "secret"}`)
	serde.MaybeFail("round trip", nil, serde.Expect(newobj,
		map[string]interface{}{"id": "1", "profile": "secret-x"}))
}

// Holding an object, the field stays untyped and is skipped.
func TestJSONSchemaSerdeCELFieldUntypedMinLengthObject(t *testing.T) {
	newobj := celFieldJSON(t, variantSchema(`{"minLength": 3, "confluent:tags": ["PII"]}`),
		[]string{"PII"}, "value + '-x'", `{"id": "1", "profile": {"ssn": "secret"}}`)
	serde.MaybeFail("round trip", nil, serde.Expect(newobj, map[string]interface{}{
		"id": "1", "profile": map[string]interface{}{"ssn": "secret"}}))
}

// celFieldJSON writes message under one CEL_FIELD write rule and reads it back without it.
func celFieldJSON(t *testing.T, schema string, tags []string, expr string,
	message string) map[string]interface{} {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	celRule := schemaregistry.Rule{
		Name: "test-cel",
		Kind: "TRANSFORM",
		Mode: "WRITE",
		Type: "CEL_FIELD",
		Tags: tags,
		Expr: expr,
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{celRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     schema,
		SchemaType: "JSON",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	var obj interface{}
	serde.MaybeFail("message", json.Unmarshal([]byte(message), &obj))
	payload, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deser, err := NewDeserializer(client, serde.ValueSerde, NewDeserializerConfig())
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	var newobj map[string]interface{}
	err = deser.DeserializeInto("topic1", payload, &newobj)
	serde.MaybeFail("deserialization", err)
	return newobj
}

func assertTypeNotSupported(t *testing.T, err error, typeName string) {
	t.Helper()
	want := "type '" + typeName + "' not supported for encryption"
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("expected an error containing %q, got %v", want, err)
	}
}

// An element of an array with no item schema is untyped.
func TestJSONSchemaSerdeEncryptionArrayWithoutItems(t *testing.T) {
	assertVariantEncryptionRejected(t, `{"type": "array", "confluent:tags": ["PII"]}`,
		`["secret"]`)
}

func TestJSONSchemaSerdeEncryptionEmptyArrayWithoutItems(t *testing.T) {
	assertEncryptedRoundTrip(t, variantSchema(`{"type": "array", "confluent:tags": ["PII"]}`),
		"PII", `{"id": "1", "profile": []}`, "")
}

const tupleSchema = `{"$schema": "http://json-schema.org/draft-07/schema#", "type": "object", ` +
	`"properties": {"id": {"type": "string"}, "profile": {"type": "array", ` +
	`"items": [{"type": "string"}], "confluent:tags": ["PII"]}}}`

// A tuple is not walked: a tagged one is handed to the rule whole, as an array.
func TestJSONSchemaSerdeEncryptionTuple(t *testing.T) {
	_, _, err := encryptJSON(t, tupleSchema, "PII", `{"id": "1", "profile": ["secret"]}`)
	assertTypeNotSupported(t, err, "ARRAY")
}

func TestJSONSchemaSerdeEncryptionEmptyTuple(t *testing.T) {
	assertEncryptedRoundTrip(t, tupleSchema, "PII", `{"id": "1", "profile": []}`, "")
}

func TestJSONSchemaSerdeEncryptionPrefixItems(t *testing.T) {
	_, _, err := encryptJSON(t,
		variantSchema(`{"type": "array", "prefixItems": [{"type": "string"}], "confluent:tags": ["PII"]}`),
		"PII", `{"id": "1", "profile": ["secret"]}`)
	assertTypeNotSupported(t, err, "ARRAY")
}

// An untagged tuple is written and read back exactly as given.
func TestJSONSchemaSerdeEncryptionUntaggedTuple(t *testing.T) {
	schema := `{"$schema": "http://json-schema.org/draft-07/schema#", "type": "object", ` +
		`"properties": {"id": {"type": "string"}, "profile": {"type": "array", "items": [` +
		`{"type": "array", "items": {"type": "string"}}, {}, ` +
		`{"type": "object", "properties": {"k": {"type": "number"}}}]}}}`
	message := `{"id": "1", "profile": [["a", "b"], null, {"k": 1}]}`
	payload, _, err := encryptJSON(t, schema, "PII", message)
	serde.MaybeFail("serialization", err)
	var written, expected map[string]interface{}
	serde.MaybeFail("payload", json.Unmarshal(payload[5:], &written))
	serde.MaybeFail("message", json.Unmarshal([]byte(message), &expected))
	serde.MaybeFail("written", nil, serde.Expect(written, expected))
	assertEncryptedRoundTrip(t, schema, "PII", message, "")
}

// An object with no declared properties is handed to the rule whole.
func TestJSONSchemaSerdeEncryptionObjectWithoutProperties(t *testing.T) {
	_, _, err := encryptJSON(t, variantSchema(`{"type": "object", "confluent:tags": ["PII"]}`),
		"PII", `{"id": "1", "profile": {"ssn": "secret"}}`)
	assertTypeNotSupported(t, err, "MAP")
}

func TestJSONSchemaSerdeEncryptionEmptyObjectWithoutProperties(t *testing.T) {
	assertEncryptedRoundTrip(t, variantSchema(`{"type": "object", "confluent:tags": ["PII"]}`),
		"PII", `{"id": "1", "profile": {}}`, "")
}

func TestJSONSchemaSerdeEncryptionMapOfStrings(t *testing.T) {
	_, _, err := encryptJSON(t, variantSchema(`{"type": "object", `+
		`"additionalProperties": {"type": "string"}, "confluent:tags": ["PII"]}`),
		"PII", `{"id": "1", "profile": {"k": "secret"}}`)
	assertTypeNotSupported(t, err, "MAP")
}

// A conjunct with nothing to walk is skipped when another is concrete.
func TestJSONSchemaSerdeEncryptionAllOfArrayAndMinItems(t *testing.T) {
	assertEncryptedRoundTrip(t, variantSchema(`{"allOf": [{"type": "array", "items": `+
		`{"type": "string"}}, {"minItems": 1}], "confluent:tags": ["PII"]}`),
		"PII", `{"id": "1", "profile": ["secret"]}`, "secret")
}

// street carries the tag itself: an object's tag does not reach its properties in this client.
func TestJSONSchemaSerdeEncryptionAllOfRefAndRequired(t *testing.T) {
	schema := `{"type": "object", "definitions": {"Address": {"type": "object", ` +
		`"properties": {"street": {"type": "string", "confluent:tags": ["PII"]}}}}, ` +
		`"properties": {"id": {"type": "string"}, "profile": ` +
		`{"allOf": [{"$ref": "#/definitions/Address"}, {"required": ["street"]}]}}}`
	assertEncryptedRoundTrip(t, schema, "PII", `{"id": "1", "profile": {"street": "secret"}}`,
		"secret")
}

// A not or an if beside a type, or in a combined schema next to a concrete branch, does not
// change how the string is encrypted.
func TestJSONSchemaSerdeEncryptionStringWithNot(t *testing.T) {
	assertProfileEncryptedOnce(t, `{"type": "string", "not": {"const": "x"}, "confluent:tags": ["PII"]}`)
}

func TestJSONSchemaSerdeEncryptionStringWithIf(t *testing.T) {
	assertProfileEncryptedOnce(t, `{"type": "string", "if": {"minLength": 1}, `+
		`"then": {"maxLength": 100}, "confluent:tags": ["PII"]}`)
}

func TestJSONSchemaSerdeEncryptionAllOfStringAndNot(t *testing.T) {
	assertProfileEncryptedOnce(t,
		`{"allOf": [{"type": "string"}, {"not": {"const": "x"}}], "confluent:tags": ["PII"]}`)
}

func TestJSONSchemaSerdeEncryptionAnyOfStringAndNotString(t *testing.T) {
	assertProfileEncryptedOnce(t,
		`{"anyOf": [{"type": "string"}, {"not": {"type": "string"}}], "confluent:tags": ["PII"]}`)
}

// Both branches are valid; the untyped one is skipped beside the concrete one.
func TestJSONSchemaSerdeEncryptionAnyOfStringAndNot(t *testing.T) {
	assertProfileEncryptedOnce(t,
		`{"anyOf": [{"type": "string"}, {"not": {"const": "x"}}], "confluent:tags": ["PII"]}`)
}

// A valid anyOf branch with nothing to walk is skipped beside a concrete valid branch.
func TestJSONSchemaSerdeEncryptionAnyOfArrayAndArrayWithoutItems(t *testing.T) {
	assertArrayProfileEncryptedOnce(t, `{"anyOf": [{"type": "array", "items": {"type": "string"}}, `+
		`{"type": "array"}], "confluent:tags": ["PII"]}`)
}

func TestJSONSchemaSerdeEncryptionAnyOfArrayAndMinItems(t *testing.T) {
	assertArrayProfileEncryptedOnce(t, `{"anyOf": [{"type": "array", "items": {"type": "string"}}, `+
		`{"minItems": 1}], "confluent:tags": ["PII"]}`)
}

func TestJSONSchemaSerdeEncryptionAnyOfStringAndObject(t *testing.T) {
	assertProfileEncryptedOnce(t,
		`{"anyOf": [{"type": "string"}, {"type": "object"}], "confluent:tags": ["PII"]}`)
}

// An explicit {} branch is still walked, so the variant is rejected.
func TestJSONSchemaSerdeEncryptionAnyOfStringAndEmpty(t *testing.T) {
	assertVariantEncryptionRejected(t,
		`{"anyOf": [{"type": "string"}, {}], "confluent:tags": ["PII"]}`, `"secret"`)
}

// assertArrayProfileEncryptedOnce writes ["secret"] to a field of the given schema, and checks
// it round-trips, is not in the payload, and its element has the length of one encryption.
func assertArrayProfileEncryptedOnce(t *testing.T, profileSchema string) {
	t.Helper()
	message := `{"id": "1", "profile": ["secret"]}`
	assertEncryptedRoundTrip(t, variantSchema(profileSchema), "PII", message, "secret")
	once := encryptedProfile(t, `{"type": "string", "confluent:tags": ["PII"]}`,
		`{"id": "1", "profile": "secret"}`)
	payload, _, err := encryptJSON(t, variantSchema(profileSchema), "PII", message)
	serde.MaybeFail("serialization", err)
	var doc struct {
		Profile []string `json:"profile"`
	}
	serde.MaybeFail("payload", json.Unmarshal(payload[5:], &doc))
	if got := doc.Profile[0]; len(got) != len(once) {
		t.Errorf("expected one encryption: ciphertext %q, one encryption %q", got, once)
	}
}

// A combined conjunct is concrete only if one of its parts is, so this one is skipped.
func TestJSONSchemaSerdeEncryptionAllOfNestedNotConcrete(t *testing.T) {
	assertProfileEncryptedOnce(t, `{"allOf": [{"type": "string"}, `+
		`{"allOf": [{"not": {"const": "x"}}, {"minItems": 1}]}], "confluent:tags": ["PII"]}`)
}

// A branch or conjunct from which an explicit {} can be reached is walked, so it is rejected.
func TestJSONSchemaSerdeEncryptionAnyOfNestedEmpty(t *testing.T) {
	assertVariantEncryptionRejected(t, `{"anyOf": [{"type": "object", "properties": `+
		`{"label": {"type": "string"}}}, {"anyOf": [{}, {"not": {"type": "null"}}]}], `+
		`"confluent:tags": ["PII"]}`, `{"label": "public", "ssn": "123-45-6789"}`)
}

func TestJSONSchemaSerdeEncryptionAllOfNestedEmpty(t *testing.T) {
	assertVariantEncryptionRejected(t,
		`{"allOf": [{"type": "string"}, {"allOf": [{}]}], "confluent:tags": ["PII"]}`, `"secret"`)
}

func TestJSONSchemaSerdeEncryptionAnyOfObjectAndEmpty(t *testing.T) {
	assertVariantEncryptionRejected(t, `{"anyOf": [{"type": "object", "properties": `+
		`{"label": {"type": "string"}}}, {}], "confluent:tags": ["PII"]}`,
		`{"label": "public", "ssn": "123-45-6789"}`)
}

// The node's own items or properties count as concrete beside a combinator of constraints.
func TestJSONSchemaSerdeEncryptionItemsBesideAllOf(t *testing.T) {
	assertArrayProfileEncryptedOnce(t, `{"type": "array", "items": {"type": "string"}, `+
		`"allOf": [{"minItems": 1}], "confluent:tags": ["PII"]}`)
}

func TestJSONSchemaSerdeEncryptionItemsBesideAnyOf(t *testing.T) {
	assertArrayProfileEncryptedOnce(t, `{"type": "array", "items": {"type": "string"}, `+
		`"anyOf": [{"minItems": 1}], "confluent:tags": ["PII"]}`)
}

func TestJSONSchemaSerdeEncryptionItemsBesideOneOf(t *testing.T) {
	assertArrayProfileEncryptedOnce(t, `{"type": "array", "items": {"type": "string"}, `+
		`"oneOf": [{"minItems": 1}], "confluent:tags": ["PII"]}`)
}

// An untagged rule encrypts id and pin, skipping the constraint-only branch.
func TestJSONSchemaSerdeEncryptionPropertiesBesideAnyOfUntaggedRule(t *testing.T) {
	assertEncryptedRoundTrip(t, variantSchema(`{"type": "object", "anyOf": [{"required": ["pin"]}], `+
		`"properties": {"pin": {"type": "string"}}}`), "",
		`{"id": "1", "profile": {"pin": "secret"}}`, "secret")
}

// An explicit {} conjunct is still walked beside the node's own items, so it is rejected.
func TestJSONSchemaSerdeEncryptionItemsBesideAllOfEmpty(t *testing.T) {
	assertVariantEncryptionRejected(t, `{"type": "array", "items": {"type": "string"}, `+
		`"allOf": [{}], "confluent:tags": ["PII"]}`, `["secret"]`)
}

// A $ref-to-{} child of a tagged object takes the object's tags, like a plain {} child.
func TestJSONSchemaSerdeEncryptionRefToEmptyInTaggedObject(t *testing.T) {
	schema := `{"type": "object", "definitions": {"Any": {}}, "properties": {"id": {"type": "string"}, ` +
		`"profile": {"type": "object", "confluent:tags": ["PII"], "properties": ` +
		`{"name": {"type": "string"}, "extra": {"$ref": "#/definitions/Any"}}}}}`
	_, _, err := encryptJSON(t, schema, "PII",
		`{"id": "1", "profile": {"name": "bob", "extra": {"ssn": "123-45-6789"}}}`)
	assertAnyNotSupported(t, err)
}

func TestJSONSchemaSerdeEncryptionRefToEmptyInTaggedObjectNull(t *testing.T) {
	schema := `{"type": "object", "definitions": {"Any": {}}, "properties": {"id": {"type": "string"}, ` +
		`"profile": {"type": "object", "confluent:tags": ["PII"], "properties": ` +
		`{"name": {"type": "string"}, "extra": {"$ref": "#/definitions/Any"}}}}}`
	assertEncryptedRoundTrip(t, schema, "PII",
		`{"id": "1", "profile": {"name": "bob", "extra": null}}`, "")
}

// The node's own properties or items count only for a value they apply to, so here the
// string-keyword part still types the string.
func TestJSONSchemaSerdeEncryptionPropertiesBesideAllOfString(t *testing.T) {
	assertProfileEncryptedOnce(t, `{"allOf": [{"minLength": 1}], `+
		`"properties": {"x": {"type": "string"}}, "confluent:tags": ["PII"]}`)
}

func TestJSONSchemaSerdeEncryptionItemsBesideAnyOfString(t *testing.T) {
	assertProfileEncryptedOnce(t, `{"anyOf": [{"minLength": 1}], `+
		`"items": {"type": "string"}, "confluent:tags": ["PII"]}`)
}

// A $ref beside "type": "array" is followed before the array is taken to have no items.
func TestJSONSchemaSerdeEncryptionArrayTypeBesideRef(t *testing.T) {
	schema := `{"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object", ` +
		`"$defs": {"strings": {"type": "array", "items": {"type": "string"}}}, ` +
		`"properties": {"id": {"type": "string"}, "profile": {"type": "array", ` +
		`"$ref": "#/$defs/strings", "confluent:tags": ["PII"]}}}`
	assertEncryptedRoundTrip(t, schema, "PII", `{"id": "1", "profile": ["secret"]}`, "secret")
}

// A nil map or slice marshals to null, so it passes as a null does.
func TestJSONSchemaSerdeEncryptionNilMapAndSlice(t *testing.T) {
	for _, c := range []struct {
		profileSchema string
		value         interface{}
	}{
		{`{"type": "object", "confluent:tags": ["PII"]}`, map[string]interface{}(nil)},
		{`{"type": "array", "confluent:tags": ["PII"]}`, []interface{}(nil)},
		{`{"confluent:tags": ["PII"]}`, map[string]interface{}(nil)},
		{`{"confluent:tags": ["PII"]}`, []interface{}(nil)},
	} {
		payload, _, err := encryptJSONValue(t, variantSchema(c.profileSchema), "PII",
			map[string]interface{}{"id": "1", "profile": c.value})
		serde.MaybeFail("serialization", err)
		if got := string(payload[5:]); got != `{"id":"1","profile":null}` {
			t.Errorf("%s: expected a null profile, got %s", c.profileSchema, got)
		}
	}
}
