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

package protobuf

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	_ "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/rules/cel"
	_ "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/rules/encryption/awskms"
	_ "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/rules/encryption/azurekms"
	_ "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/rules/encryption/gcpkms"
	_ "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/rules/encryption/hcvault"
	_ "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/rules/encryption/localkms"
	_ "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/rules/jsonata"

	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"
	typepb "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/confluent/type"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde/variant"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/test"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

const (
	authorSchema = `
 syntax = "proto3";
 
 package test;
 option go_package="../test";
 
 import "confluent/meta.proto";
 
 message Author {
	 string name = 1 [
		(confluent.field_meta).tags = "PII"
	 ];
	 int32 id = 2;
	 bytes picture = 3 [
		(confluent.field_meta).tags = "PII"
	 ];
	 repeated string works = 4;
     oneof pii_oneof {
         Pizza oneof_message = 5;
         string oneof_string = 6 [(.confluent.field_meta).tags = "PII"];
     }
 }
 
 message Pizza {
	 string size = 1;
	 repeated string toppings = 2;
 }
 `
	widgetSchema = `
 syntax = "proto3";
 
 package test;
 option go_package="../test";
 
 message Widget {
		 string name = 1;
		 int32 size = 2;
		 int32 version = 3;
 }
 `
	newWidgetSchema = `
 syntax = "proto3";
 
 package test;
 option go_package="../test";
 
 message NewWidget {
		 string name = 1;
		 int32 height = 2;
		 int32 version = 3;
 }
 `
	newerWidgetSchema = `
 syntax = "proto3";
 
 package test;
 option go_package="../test";
 
 message NewerWidget {
		 string name = 1;
		 int32 length = 2;
		 int32 version = 3;
 }
 `
)

func TestProtobufSerdeWithSimple(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	ser, err := NewSerializer(client, serde.ValueSerde, NewSerializerConfig())
	serde.MaybeFail("Serializer configuration", err)

	obj := test.Author{
		Name:     "Kafka",
		Id:       123,
		Works:    []string{"The Castle", "The Trial"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}
	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deser, err := NewDeserializer(client, serde.ValueSerde, NewDeserializerConfig())
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	newobj, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(proto.Message).ProtoReflect(), obj.ProtoReflect()))

	// serialize second object
	obj = test.Author{
		Name:     "Kierkegaard",
		Id:       123,
		Works:    []string{"Fear And Trembling"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}
	bytes, err = ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	newobj, err = deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(proto.Message).ProtoReflect(), obj.ProtoReflect()))

	err = deser.DeserializeInto("topic1", bytes, newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(proto.Message).ProtoReflect(), obj.ProtoReflect()))
}

func TestProtobufSerdeWithGuidInHeader(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	ser, err := NewSerializer(client, serde.ValueSerde, NewSerializerConfig())
	serde.MaybeFail("Serializer configuration", err)

	ser.SchemaIDSerializer = serde.HeaderSchemaIDSerializer

	obj := test.Author{
		Name:     "Kafka",
		Id:       123,
		Works:    []string{"The Castle", "The Trial"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}
	headers, bytes, err := ser.SerializeWithHeaders("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deser, err := NewDeserializer(client, serde.ValueSerde, NewDeserializerConfig())
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	newobj, err := deser.DeserializeWithHeaders("topic1", headers, bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(proto.Message).ProtoReflect(), obj.ProtoReflect()))

	// serialize second object
	obj = test.Author{
		Name:     "Kierkegaard",
		Id:       123,
		Works:    []string{"Fear And Trembling"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}
	headers, bytes, err = ser.SerializeWithHeaders("topic1", &obj)
	serde.MaybeFail("serialization", err)

	newobj, err = deser.DeserializeWithHeaders("topic1", headers, bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(proto.Message).ProtoReflect(), obj.ProtoReflect()))

	err = deser.DeserializeWithHeadersInto("topic1", headers, bytes, newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(proto.Message).ProtoReflect(), obj.ProtoReflect()))
}

func TestProtobufSerdeWithSecondMessage(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	ser, err := NewSerializer(client, serde.ValueSerde, NewSerializerConfig())
	serde.MaybeFail("Serializer configuration", err)

	obj := test.Pizza{
		Size:     "Extra extra large",
		Toppings: []string{"anchovies", "mushrooms"},
	}
	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deser, err := NewDeserializer(client, serde.ValueSerde, NewDeserializerConfig())
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	newobj, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(proto.Message).ProtoReflect(), obj.ProtoReflect()))
}

func TestProtobufSerdeWithNestedMessage(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	ser, err := NewSerializer(client, serde.ValueSerde, NewSerializerConfig())
	serde.MaybeFail("Serializer configuration", err)

	obj := test.NestedMessage_InnerMessage{
		Id: "inner",
	}
	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deser, err := NewDeserializer(client, serde.ValueSerde, NewDeserializerConfig())
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	newobj, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(proto.Message).ProtoReflect(), obj.ProtoReflect()))
}

func TestProtobufSerdeWithReference(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	ser, err := NewSerializer(client, serde.ValueSerde, NewSerializerConfig())
	serde.MaybeFail("Serializer configuration", err)

	msg := test.TestMessage{
		TestString:   "hi",
		TestBool:     true,
		TestBytes:    []byte{1, 2},
		TestDouble:   1.23,
		TestFloat:    3.45,
		TestFixed32:  67,
		TestFixed64:  89,
		TestInt32:    100,
		TestInt64:    200,
		TestSfixed32: 300,
		TestSfixed64: 400,
		TestSint32:   500,
		TestSint64:   600,
		TestUint32:   700,
		TestUint64:   800,
	}
	obj := test.DependencyMessage{
		IsActive:     true,
		TestMesssage: &msg,
	}
	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deser, err := NewDeserializer(client, serde.ValueSerde, NewDeserializerConfig())
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	newobj, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(proto.Message).ProtoReflect(), obj.ProtoReflect()))
}

func TestProtobufSerdeWithCustomReferenceSubjectName(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	clientForCustomStrategy, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)
	clientForDefaultStrategy, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serForCustomStrategy, err := NewSerializer(clientForCustomStrategy, serde.ValueSerde, NewSerializerConfig())
	serde.MaybeFail("Serializer configuration", err)

	serForDefaultStrategy, err := NewSerializer(clientForDefaultStrategy, serde.ValueSerde, NewSerializerConfig())
	serde.MaybeFail("Serializer configuration", err)

	serForCustomStrategy.ReferenceSubjectNameStrategy = func(fileName string, schema schemaregistry.SchemaInfo) (string, error) {
		name := fileName
		return "prefix/" + name, nil
	}

	msg := test.TestMessage{
		TestString:   "hi",
		TestBool:     true,
		TestBytes:    []byte{1, 2},
		TestDouble:   1.23,
		TestFloat:    3.45,
		TestFixed32:  67,
		TestFixed64:  89,
		TestInt32:    100,
		TestInt64:    200,
		TestSfixed32: 300,
		TestSfixed64: 400,
		TestSint32:   500,
		TestSint64:   600,
		TestUint32:   700,
		TestUint64:   800,
	}
	obj := test.DependencyMessage{
		IsActive:     true,
		TestMesssage: &msg,
	}

	_, err = serForCustomStrategy.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)
	_, err = serForDefaultStrategy.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	topic1ValueCustomStrategyMetadata, err := clientForCustomStrategy.GetSchemaMetadata("topic1-value", 1)
	serde.MaybeFail("GetSchemaMetadata", err)
	serde.MaybeFail("references",
		err,
		serde.Expect(
			topic1ValueCustomStrategyMetadata.References,
			[]schemaregistry.Reference{
				{
					Subject: "prefix/test.proto",
					Name:    "test.proto",
					Version: 1,
				},
			},
		),
	)
	_, err = clientForCustomStrategy.GetSchemaMetadata("prefix/test.proto", 1)
	serde.MaybeFail("GetSchemaMetadata", err)

	topic1ValueDefaultStrategyMetadata, err := clientForDefaultStrategy.GetSchemaMetadata("topic1-value", 1)
	serde.MaybeFail("GetSchemaMetadata", err)
	serde.MaybeFail("references",
		err,
		serde.Expect(
			topic1ValueDefaultStrategyMetadata.References,
			[]schemaregistry.Reference{
				{
					Subject: "test.proto",
					Name:    "test.proto",
					Version: 1,
				},
			},
		),
	)
	_, err = clientForDefaultStrategy.GetSchemaMetadata("test.proto", 1)
	serde.MaybeFail("GetSchemaMetadata", err)
}

func TestProtobufSerdeWithCycle(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	ser, err := NewSerializer(client, serde.ValueSerde, NewSerializerConfig())
	serde.MaybeFail("Serializer configuration", err)

	inner := test.LinkedList{
		Value: 100,
	}
	obj := test.LinkedList{
		Value: 1,
		Next:  &inner,
	}
	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deser, err := NewDeserializer(client, serde.ValueSerde, NewDeserializerConfig())
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	newobj, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(proto.Message).ProtoReflect(), obj.ProtoReflect()))
}

func TestProtobufSerdeEmptyMessage(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")
	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)
	deser, err := NewDeserializer(client, serde.ValueSerde, NewDeserializerConfig())
	serde.MaybeFail("Deserializer configuration", err)

	_, err = deser.Deserialize("topic1", nil)
	serde.MaybeFail("deserialization", err)
	_, err = deser.Deserialize("topic1", []byte{})
	serde.MaybeFail("deserialization", err)
}

func TestProtobufSerdeWithCELCondition(t *testing.T) {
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
		Expr: "message.name == 'Kafka'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     authorSchema,
		SchemaType: "PROTOBUF",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := test.Author{
		Name:     "Kafka",
		Id:       123,
		Picture:  []byte{1, 2},
		Works:    []string{"The Castle", "The Trial"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	newobj, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(proto.Message).ProtoReflect(), obj.ProtoReflect()))
}

func TestProtobufSerdeWithCELConditionFail(t *testing.T) {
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
		Expr: "message.name != 'Kafka'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     authorSchema,
		SchemaType: "PROTOBUF",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := test.Author{
		Name:     "Kafka",
		Id:       123,
		Picture:  []byte{1, 2},
		Works:    []string{"The Castle", "The Trial"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}

	_, err = ser.Serialize("topic1", &obj)
	var ruleErr serde.RuleConditionErr
	errors.As(err, &ruleErr)
	serde.MaybeFail("serialization", nil, serde.Expect(encRule, *ruleErr.Rule))
}

func TestProtobufSerdeWithCELFieldTransform(t *testing.T) {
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
		Schema:     authorSchema,
		SchemaType: "PROTOBUF",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := test.Author{
		Name:     "Kafka",
		Id:       123,
		Picture:  []byte{1, 2},
		Works:    []string{"The Castle", "The Trial"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	obj2 := test.Author{
		Name:     "Kafka-suffix",
		Id:       123,
		Picture:  []byte{1, 2},
		Works:    []string{"The Castle-suffix", "The Trial-suffix"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof-suffix"},
	}

	newobj, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(proto.Message).ProtoReflect(), obj2.ProtoReflect()))
}

func TestProtobufSerdeWithCELFieldCondition(t *testing.T) {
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
		Expr: "name == 'name' ; value == 'Kafka'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     authorSchema,
		SchemaType: "PROTOBUF",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := test.Author{
		Name:     "Kafka",
		Id:       123,
		Picture:  []byte{1, 2},
		Works:    []string{"The Castle", "The Trial"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	newobj, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(proto.Message).ProtoReflect(), obj.ProtoReflect()))
}

func TestProtobufSerdeWithCELFieldConditionFail(t *testing.T) {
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
		Expr: "name == 'name' ; value == 'hi'",
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{encRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     authorSchema,
		SchemaType: "PROTOBUF",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := test.Author{
		Name:     "Kafka",
		Id:       123,
		Picture:  []byte{1, 2},
		Works:    []string{"The Castle", "The Trial"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}

	_, err = ser.Serialize("topic1", &obj)
	var ruleErr serde.RuleConditionErr
	errors.As(err, &ruleErr)
	serde.MaybeFail("serialization", nil, serde.Expect(ruleErr, serde.RuleConditionErr{Rule: &encRule}))
}

func TestProtobufSerdeEncryption(t *testing.T) {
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
		Schema:     authorSchema,
		SchemaType: "PROTOBUF",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := test.Author{
		Name:     "Kafka",
		Id:       123,
		Picture:  []byte{1, 2},
		Works:    []string{"The Castle", "The Trial"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deserConfig.RuleConfig = map[string]string{
		"secret": "mysecret",
	}
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	newobj, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(*test.Author).Name, obj.Name))

	err = deser.DeserializeInto("topic1", bytes, newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(*test.Author).Name, obj.Name))
}

func TestProtobufSerdePayloadEncryption(t *testing.T) {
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
		Schema:     authorSchema,
		SchemaType: "PROTOBUF",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	obj := test.Author{
		Name:     "Kafka",
		Id:       123,
		Picture:  []byte{1, 2},
		Works:    []string{"The Castle", "The Trial"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}

	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deserConfig.RuleConfig = map[string]string{
		"secret": "mysecret",
	}
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	newobj, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(*test.Author).Name, obj.Name))

	err = deser.DeserializeInto("topic1", bytes, newobj)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(*test.Author).Name, obj.Name))
}

func TestProtobufSerdeJSONataFullyCompatible(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	rule1To2 := "$merge([$sift($, function($v, $k) {$k != 'size'}), {'height': $.'size'}])"
	rule2To1 := "$merge([$sift($, function($v, $k) {$k != 'height'}), {'size': $.'height'}])"
	rule2To3 := "$merge([$sift($, function($v, $k) {$k != 'height'}), {'length': $.'height'}])"
	rule3To2 := "$merge([$sift($, function($v, $k) {$k != 'length'}), {'height': $.'length'}])"

	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	widget := test.Widget{
		Name:    "alice",
		Size:    123,
		Version: 1,
	}

	info := schemaregistry.SchemaInfo{
		Schema:     widgetSchema,
		SchemaType: "PROTOBUF",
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

	newWidget := test.NewWidget{
		Name:    "alice",
		Height:  123,
		Version: 1,
	}

	info = schemaregistry.SchemaInfo{
		Schema:     newWidgetSchema,
		SchemaType: "PROTOBUF",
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

	newerWidget := test.NewerWidget{
		Name:    "alice",
		Length:  123,
		Version: 1,
	}

	info = schemaregistry.SchemaInfo{
		Schema:     newerWidgetSchema,
		SchemaType: "PROTOBUF",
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

	deserializeWithAllVersions(client, ser1, bytes, &widget, &newWidget, &newerWidget)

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

	deserializeWithAllVersions(client, ser2, bytes, &widget, &newWidget, &newerWidget)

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

	deserializeWithAllVersions(client, ser3, bytes, &widget, &newWidget, &newerWidget)
}

func deserializeWithAllVersions(client schemaregistry.Client, ser *Serializer,
	bytes []byte, widget *test.Widget, newWidget *test.NewWidget, newerWidget *test.NewerWidget) {
	deserConfig1 := NewDeserializerConfig()
	deserConfig1.UseLatestWithMetadata = map[string]string{
		"application.version": "v1",
	}

	deser1, err := NewDeserializer(client, serde.ValueSerde, deserConfig1)
	serde.MaybeFail("Deserializer configuration", err)
	deser1.Client = ser.Client
	err = deser1.ProtoRegistry.RegisterMessage(widget.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	newobj, err := deser1.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(proto.Message).ProtoReflect(), widget.ProtoReflect()))

	deserConfig2 := NewDeserializerConfig()
	deserConfig2.UseLatestWithMetadata = map[string]string{
		"application.version": "v2",
	}

	deser2, err := NewDeserializer(client, serde.ValueSerde, deserConfig2)
	serde.MaybeFail("Deserializer configuration", err)
	deser2.Client = ser.Client
	err = deser2.ProtoRegistry.RegisterMessage(newWidget.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	newobj, err = deser2.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(proto.Message).ProtoReflect(), newWidget.ProtoReflect()))

	deserConfig3 := NewDeserializerConfig()
	deserConfig3.UseLatestWithMetadata = map[string]string{
		"application.version": "v3",
	}

	deser3, err := NewDeserializer(client, serde.ValueSerde, deserConfig3)
	serde.MaybeFail("Deserializer configuration", err)
	deser3.Client = ser.Client
	err = deser3.ProtoRegistry.RegisterMessage(newerWidget.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	newobj, err = deser3.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(newobj.(proto.Message).ProtoReflect(), newerWidget.ProtoReflect()))
}

func BenchmarkProtobufSerWithReference(b *testing.B) {
	serde.MaybeFail = serde.InitFailFuncBenchmark(b)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	ser, err := NewSerializer(client, serde.ValueSerde, NewSerializerConfig())
	serde.MaybeFail("Serializer configuration", err)

	msg := test.TestMessage{
		TestString:   "hi",
		TestBool:     true,
		TestBytes:    []byte{1, 2},
		TestDouble:   1.23,
		TestFloat:    3.45,
		TestFixed32:  67,
		TestFixed64:  89,
		TestInt32:    100,
		TestInt64:    200,
		TestSfixed32: 300,
		TestSfixed64: 400,
		TestSint32:   500,
		TestSint64:   600,
		TestUint32:   700,
		TestUint64:   800,
	}
	obj := test.DependencyMessage{
		IsActive:     true,
		TestMesssage: &msg,
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ser.Serialize("topic1", &obj)
	}
}

func BenchmarkProtobufSerWithReferenceCached(b *testing.B) {
	serde.MaybeFail = serde.InitFailFuncBenchmark(b)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConf := NewSerializerConfig()
	serConf.CacheSchemas = true
	ser, err := NewSerializer(client, serde.ValueSerde, serConf)
	serde.MaybeFail("Serializer configuration", err)

	msg := test.TestMessage{
		TestString:   "hi",
		TestBool:     true,
		TestBytes:    []byte{1, 2},
		TestDouble:   1.23,
		TestFloat:    3.45,
		TestFixed32:  67,
		TestFixed64:  89,
		TestInt32:    100,
		TestInt64:    200,
		TestSfixed32: 300,
		TestSfixed64: 400,
		TestSint32:   500,
		TestSint64:   600,
		TestUint32:   700,
		TestUint64:   800,
	}
	obj := test.DependencyMessage{
		IsActive:     true,
		TestMesssage: &msg,
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ser.Serialize("topic1", &obj)
	}
}

func BenchmarkProtobufDeserWithReference(b *testing.B) {
	serde.MaybeFail = serde.InitFailFuncBenchmark(b)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	ser, err := NewSerializer(client, serde.ValueSerde, NewSerializerConfig())
	serde.MaybeFail("Serializer configuration", err)

	msg := test.TestMessage{
		TestString:   "hi",
		TestBool:     true,
		TestBytes:    []byte{1, 2},
		TestDouble:   1.23,
		TestFloat:    3.45,
		TestFixed32:  67,
		TestFixed64:  89,
		TestInt32:    100,
		TestInt64:    200,
		TestSfixed32: 300,
		TestSfixed64: 400,
		TestSint32:   500,
		TestSint64:   600,
		TestUint32:   700,
		TestUint64:   800,
	}
	obj := test.DependencyMessage{
		IsActive:     true,
		TestMesssage: &msg,
	}
	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deser, err := NewDeserializer(client, serde.ValueSerde, NewDeserializerConfig())
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		deser.Deserialize("topic1", bytes)
	}
}

func TestProtobufSerdeWithRecordNameStrategy(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.SubjectNameStrategyType = serde.RecordNameStrategyType
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	obj := test.Author{
		Name:     "Kafka",
		Id:       123,
		Works:    []string{"The Castle", "The Trial"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}
	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deserConfig.SubjectNameStrategyType = serde.RecordNameStrategyType
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	var newobj test.Author
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization into", err, serde.Expect(newobj.ProtoReflect(), obj.ProtoReflect()))

	msg, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(msg.(proto.Message).ProtoReflect(), obj.ProtoReflect()))
}

func TestProtobufSerdeWithTopicRecordNameStrategy(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	serConfig := NewSerializerConfig()
	serConfig.SubjectNameStrategyType = serde.TopicRecordNameStrategyType
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)

	obj := test.Author{
		Name:     "Kafka",
		Id:       123,
		Works:    []string{"The Castle", "The Trial"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}
	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deserConfig.SubjectNameStrategyType = serde.TopicRecordNameStrategyType
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	var newobj test.Author
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization into", err, serde.Expect(newobj.ProtoReflect(), obj.ProtoReflect()))

	msg, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(msg.(proto.Message).ProtoReflect(), obj.ProtoReflect()))
}

func TestProtobufSerdeWithAssociatedNameStrategy(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	// Register schema with a custom subject name
	info := schemaregistry.SchemaInfo{
		Schema:     authorSchema,
		SchemaType: "PROTOBUF",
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
				Lifecycle:       "STRONG",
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

	obj := test.Author{
		Name:     "Kafka",
		Id:       123,
		Works:    []string{"The Castle", "The Trial"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}
	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deserConfig.SubjectNameStrategyType = serde.AssociatedNameStrategyType
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	var newobj test.Author
	err = deser.DeserializeInto("topic1", bytes, &newobj)
	serde.MaybeFail("deserialization into", err, serde.Expect(newobj.ProtoReflect(), obj.ProtoReflect()))

	msg, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(msg.(proto.Message).ProtoReflect(), obj.ProtoReflect()))

	client.DeleteAssociations("lkc-123:topic1", "topic", []string{"value"}, true)
}

func TestProtobufSerdeWithAssociatedNameStrategyFallbackToTopic(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	// Register schema with topic name strategy (no association)
	info := schemaregistry.SchemaInfo{
		Schema:     authorSchema,
		SchemaType: "PROTOBUF",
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

	obj := test.Author{
		Name:     "Kafka",
		Id:       123,
		Works:    []string{"The Castle", "The Trial"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}
	bytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	deser, err := NewDeserializer(client, serde.ValueSerde, NewDeserializerConfig())
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	msg, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(msg.(proto.Message).ProtoReflect(), obj.ProtoReflect()))
}

func TestProtobufSerdeWithAssociatedNameStrategyFallbackNone(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	// Register schema with some subject (but no association will be created)
	info := schemaregistry.SchemaInfo{
		Schema:     authorSchema,
		SchemaType: "PROTOBUF",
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

	obj := test.Author{
		Name:     "Kafka",
		Id:       123,
		Works:    []string{"The Castle", "The Trial"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}
	_, err = ser.Serialize("topic1", &obj)
	if err == nil {
		t.Errorf("Expected error when no association found and fallback is NONE")
	}
}

func TestProtobufSerdeWithAssociatedNameStrategyWithKafkaClusterID(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	// Register schema with a custom subject name
	info := schemaregistry.SchemaInfo{
		Schema:     authorSchema,
		SchemaType: "PROTOBUF",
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
				Lifecycle:       "STRONG",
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

	obj := test.Author{
		Name:     "Kafka",
		Id:       123,
		Works:    []string{"The Castle", "The Trial"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}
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

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	msg, err := deser.Deserialize("topic1", bytes)
	serde.MaybeFail("deserialization", err, serde.Expect(msg.(proto.Message).ProtoReflect(), obj.ProtoReflect()))

	client.DeleteAssociations("lkc-my-cluster:topic1", "topic", []string{"value"}, true)
}

func TestProtobufSerdeWithAssociatedNameStrategyCaching(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	// Register schema with a custom subject name
	info := schemaregistry.SchemaInfo{
		Schema:     authorSchema,
		SchemaType: "PROTOBUF",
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
				Lifecycle:       "STRONG",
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

	obj := test.Author{
		Name:     "Kafka",
		Id:       123,
		Works:    []string{"The Castle", "The Trial"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}

	deserConfig := NewDeserializerConfig()
	deserConfig.SubjectNameStrategyType = serde.AssociatedNameStrategyType
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	// Serialize multiple times - should use cache after first call
	for i := 0; i < 5; i++ {
		bytes, err := ser.Serialize("topic1", &obj)
		serde.MaybeFail("serialization", err)

		msg, err := deser.Deserialize("topic1", bytes)
		serde.MaybeFail("deserialization", err, serde.Expect(msg.(proto.Message).ProtoReflect(), obj.ProtoReflect()))
	}

	client.DeleteAssociations("lkc-123:topic1", "topic", []string{"value"}, true)
}

func TestProtobufSerdeWithMissingMessageIndexes(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error
	conf := schemaregistry.NewConfig("mock://")

	client, err := schemaregistry.NewClient(conf)
	serde.MaybeFail("Schema Registry configuration", err)

	ser, err := NewSerializer(client, serde.ValueSerde, NewSerializerConfig())
	serde.MaybeFail("Serializer configuration", err)

	obj := test.Author{
		Name:     "Kafka",
		Id:       123,
		Works:    []string{"The Castle", "The Trial"},
		PiiOneof: &test.Author_OneofString{OneofString: "oneof"},
	}

	// serialize normally so the schema is registered and we get a valid wire-format payload.
	fullBytes, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)

	// cflt wire format is: magic(1) + schemaId(4) + msgIndexCount(1+) + protobuf
	// non-compliant producers that omit the message-index byte produce:
	//   magic(1) + schemaId(4) + protobuf
	// we can sim that by dropping byte 5 (the 0x00 shorthand count byte).
	bytesWithoutIndexes := append(fullBytes[:5:5], fullBytes[6:]...)

	deser, err := NewDeserializer(client, serde.ValueSerde, NewDeserializerConfig())
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	// Non-compliant producers that omit message-index bytes should now return a descriptive error
	// rather than silently falling back or panicking.
	_, err = deser.Deserialize("topic1", bytesWithoutIndexes)
	if err == nil {
		t.Fatal("expected error for missing message indexes, got nil")
	}
	if !strings.Contains(err.Error(), "message indexes are absent or malformed") {
		t.Fatalf("expected error to contain 'message indexes are absent or malformed', got: %v", err)
	}
}

const valueTypesSchema = `
syntax = "proto3";

package test;
option go_package="../test";

import "confluent/meta.proto";
import "confluent/type/decimal.proto";
import "confluent/type/variant.proto";
import "google/protobuf/timestamp.proto";

message ValueTypes {
  confluent.type.Decimal amount = 1 [(confluent.field_meta) = { tags: "AMOUNT" }];
  google.protobuf.Timestamp ts = 2 [(confluent.field_meta) = { tags: "TS" }];
  confluent.type.Variant data = 3 [(confluent.field_meta) = { tags: "DATA" }];
  string label = 4 [(confluent.field_meta) = { tags: "LABEL" }];
  int32 count = 5;
}
`

func TestProtobufSerdeEncryptionVariant(t *testing.T) {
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
		Tags: []string{"DATA"},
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
		Schema:     valueTypesSchema,
		SchemaType: "PROTOBUF",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	v, err := variant.ParseJSON(`{"ssn": "123-45-6789"}`)
	serde.MaybeFail("variant", err)
	obj := test.ValueTypes{
		Data:  &typepb.Variant{Metadata: v.MetadataBytes(), Value: v.ValueBytes()},
		Label: "hi",
	}

	payload, err := ser.Serialize("topic1", &obj)
	serde.MaybeFail("serialization", err)
	// The metadata holds the key "ssn" and the value the string, so both must be encrypted.
	for _, plaintext := range []string{"ssn", "123-45-6789"} {
		if bytes.Contains(payload, []byte(plaintext)) {
			t.Errorf("variant written in plaintext: found %q", plaintext)
		}
	}

	deserConfig := NewDeserializerConfig()
	deserConfig.RuleConfig = map[string]string{
		"secret": "mysecret",
	}
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	err = deser.ProtoRegistry.RegisterMessage(obj.ProtoReflect().Type())
	serde.MaybeFail("register message", err)

	newobj, err := deser.Deserialize("topic1", payload)
	serde.MaybeFail("deserialization", err)
	if !proto.Equal(newobj.(*test.ValueTypes), &obj) {
		t.Errorf("round trip: got %v, want %v", newobj, &obj)
	}
}

// An untagged rule walks into the variant and encrypts its metadata and value as bytes.
func TestProtobufSerdeEncryptionVariantUntaggedRule(t *testing.T) {
	docSchema := `syntax = "proto3";
package test;
import "confluent/type/variant.proto";
message Doc {
  confluent.type.Variant payload = 1;
}
`
	docDesc := parseMessageDescriptor(t, docSchema, "test.Doc")
	payloadFd := docDesc.Fields().ByName("payload")
	obj := dynamicpb.NewMessage(docDesc)
	obj.Set(payloadFd, protoreflect.ValueOfMessage(ssnDynamicVariant(t, payloadFd.Message())))
	dynamicVariantEncryptionRoundTrip(t, docSchema, nil, obj)
}

const variantContainersSchema = `syntax = "proto3";
package test;
import "confluent/meta.proto";
import "confluent/type/variant.proto";
message Docs {
  repeated confluent.type.Variant items = 1 [(confluent.field_meta) = { tags: "PII" }];
  map<string, confluent.type.Variant> by_name = 2 [(confluent.field_meta) = { tags: "PII" }];
}
`

func variantContainers(t *testing.T) *dynamicpb.Message {
	desc := parseMessageDescriptor(t, variantContainersSchema, "test.Docs")
	itemsFd, byNameFd := desc.Fields().ByName("items"), desc.Fields().ByName("by_name")
	obj := dynamicpb.NewMessage(desc)
	items := obj.Mutable(itemsFd).List()
	items.Append(protoreflect.ValueOfMessage(ssnDynamicVariant(t, itemsFd.Message())))
	items.Append(protoreflect.ValueOfMessage(ssnDynamicVariant(t, itemsFd.Message())))
	byName := obj.Mutable(byNameFd).Map()
	byName.Set(protoreflect.ValueOfString("a").MapKey(),
		protoreflect.ValueOfMessage(ssnDynamicVariant(t, byNameFd.MapValue().Message())))
	return obj
}

func TestProtobufSerdeEncryptionVariantContainers(t *testing.T) {
	dynamicVariantEncryptionRoundTrip(t, variantContainersSchema, []string{"PII"},
		variantContainers(t))
}

func TestProtobufSerdeEncryptionVariantContainersUntaggedRule(t *testing.T) {
	dynamicVariantEncryptionRoundTrip(t, variantContainersSchema, nil, variantContainers(t))
}

func ssnDynamicVariant(t *testing.T, desc protoreflect.MessageDescriptor) *dynamicpb.Message {
	v, err := variant.ParseJSON(`{"ssn": "123-45-6789"}`)
	if err != nil {
		t.Fatal(err)
	}
	msg := dynamicpb.NewMessage(desc)
	msg.Set(desc.Fields().ByName("metadata"), protoreflect.ValueOfBytes(v.MetadataBytes()))
	msg.Set(desc.Fields().ByName("value"), protoreflect.ValueOfBytes(v.ValueBytes()))
	return msg
}

// dynamicVariantEncryptionRoundTrip serializes obj under an ENCRYPT rule with the given tags,
// checks that no variant's metadata (holding "ssn") or value is in plaintext, and that obj
// reads back.
func dynamicVariantEncryptionRoundTrip(t *testing.T, schema string, tags []string,
	obj *dynamicpb.Message) {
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
		SchemaType: "PROTOBUF",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	payload, err := ser.Serialize("topic1", obj)
	serde.MaybeFail("serialization", err)
	for _, plaintext := range []string{"ssn", "123-45-6789"} {
		if bytes.Contains(payload, []byte(plaintext)) {
			t.Errorf("variant written in plaintext: found %q", plaintext)
		}
	}

	deserConfig := NewDeserializerConfig()
	deserConfig.RuleConfig = map[string]string{
		"secret": "mysecret",
	}
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	newobj := dynamicpb.NewMessage(obj.Descriptor())
	err = deser.DeserializeInto("topic1", payload, newobj)
	serde.MaybeFail("deserialization", err)
	if !proto.Equal(newobj, obj) {
		t.Errorf("round trip: got %v, want %v", newobj, obj)
	}
}

// An untagged CEL_FIELD rule walks into the variant and reaches its bytes.
func TestProtobufSerdeCELFieldUntaggedReachesVariantBytes(t *testing.T) {
	serde.MaybeFail = serde.InitFailFunc(t)
	var err error

	docSchema := `syntax = "proto3";
package test;
import "confluent/type/variant.proto";
message Doc {
  confluent.type.Variant payload = 1;
}
`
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
		Expr: `typeName == 'BYTES' && name == 'value' ? b'\x0c\x05' : value`,
	}
	ruleSet := schemaregistry.RuleSet{
		DomainRules: []schemaregistry.Rule{celRule},
	}

	info := schemaregistry.SchemaInfo{
		Schema:     docSchema,
		SchemaType: "PROTOBUF",
		RuleSet:    &ruleSet,
	}

	id, err := client.Register("topic1-value", info, false)
	serde.MaybeFail("Schema registration", err)
	if id <= 0 {
		t.Errorf("Expected valid schema id, found %d", id)
	}

	docDesc := parseMessageDescriptor(t, docSchema, "test.Doc")
	payloadFd := docDesc.Fields().ByName("payload")
	original := ssnDynamicVariant(t, payloadFd.Message())
	obj := dynamicpb.NewMessage(docDesc)
	obj.Set(payloadFd, protoreflect.ValueOfMessage(original))

	payload, err := ser.Serialize("topic1", obj)
	serde.MaybeFail("serialization", err)

	deser, err := NewDeserializer(client, serde.ValueSerde, NewDeserializerConfig())
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client

	newobj := dynamicpb.NewMessage(docDesc)
	err = deser.DeserializeInto("topic1", payload, newobj)
	serde.MaybeFail("deserialization", err)

	variantDesc := payloadFd.Message()
	expected := ssnDynamicVariant(t, variantDesc)
	expected.Set(variantDesc.Fields().ByName("value"), protoreflect.ValueOfBytes([]byte{0x0c, 0x05}))
	got := newobj.Get(payloadFd).Message().Interface()
	if !proto.Equal(got, expected) {
		t.Errorf("round trip: got %v, want %v", got, expected)
	}
}

// readUnencryptedWithRule writes obj and reads it into into under a READ-only ENCRYPT rule, so
// the reader sees values that were never encrypted; rotate turns on DEK rotation. A write to
// another topic under the full rule creates the KEK first.
func readUnencryptedWithRule(t *testing.T, schema string, tags []string, rotate bool,
	obj proto.Message, into proto.Message) error {
	serde.MaybeFail = serde.InitFailFunc(t)
	client, err := schemaregistry.NewClient(schemaregistry.NewConfig("mock://"))
	serde.MaybeFail("Schema Registry configuration", err)

	params := map[string]string{
		"encrypt.kek.name":   "kek1",
		"encrypt.kms.type":   "local-kms",
		"encrypt.kms.key.id": "mykey",
	}
	if rotate {
		params["encrypt.dek.expiry.days"] = "1"
	}
	for topic, mode := range map[string]string{"topic0": "WRITEREAD", "topic1": "READ"} {
		encRule := schemaregistry.Rule{
			Name:   "test-encrypt",
			Kind:   "TRANSFORM",
			Mode:   mode,
			Type:   "ENCRYPT",
			Tags:   tags,
			Params: params,
		}
		info := schemaregistry.SchemaInfo{
			Schema:     schema,
			SchemaType: "PROTOBUF",
			RuleSet:    &schemaregistry.RuleSet{DomainRules: []schemaregistry.Rule{encRule}},
		}
		_, err = client.Register(topic+"-value", info, false)
		serde.MaybeFail("Schema registration", err)
	}

	serConfig := NewSerializerConfig()
	serConfig.AutoRegisterSchemas = false
	serConfig.UseLatestVersion = true
	serConfig.RuleConfig = map[string]string{"secret": "mysecret"}
	ser, err := NewSerializer(client, serde.ValueSerde, serConfig)
	serde.MaybeFail("Serializer configuration", err)
	_, err = ser.Serialize("topic0", obj)
	serde.MaybeFail("serialization", err)
	payload, err := ser.Serialize("topic1", obj)
	serde.MaybeFail("serialization", err)

	deserConfig := NewDeserializerConfig()
	deserConfig.RuleConfig = map[string]string{"secret": "mysecret"}
	deser, err := NewDeserializer(client, serde.ValueSerde, deserConfig)
	serde.MaybeFail("Deserializer configuration", err)
	deser.Client = ser.Client
	return deser.DeserializeInto("topic1", payload, into)
}

// An unencrypted variant with empty parts reads back unchanged, with or without DEK rotation.
func TestProtobufSerdeEncryptionVariantUnencryptedEmptyDekRotation(t *testing.T) {
	assertUnencryptedEmptyVariantReads(t, true)
}

func TestProtobufSerdeEncryptionVariantUnencryptedEmpty(t *testing.T) {
	assertUnencryptedEmptyVariantReads(t, false)
}

func assertUnencryptedEmptyVariantReads(t *testing.T, rotate bool) {
	obj := test.ValueTypes{Data: &typepb.Variant{}, Label: "hi"}
	var newobj test.ValueTypes
	err := readUnencryptedWithRule(t, valueTypesSchema, []string{"DATA"}, rotate, &obj, &newobj)
	if err != nil {
		t.Errorf("read: %v", err)
	} else if !proto.Equal(&newobj, &obj) {
		t.Errorf("got %v, want %v", &newobj, &obj)
	}
}

// A tagged bytes value too short for the version prefix is an error, not a panic.
func TestProtobufSerdeEncryptionShortBytesDekRotation(t *testing.T) {
	schema := `syntax = "proto3";
package test;
import "confluent/meta.proto";
message Doc {
  bytes payload = 1 [(confluent.field_meta) = { tags: "PII" }];
}
`
	desc := parseMessageDescriptor(t, schema, "test.Doc")
	obj := dynamicpb.NewMessage(desc)
	obj.Set(desc.Fields().ByName("payload"), protoreflect.ValueOfBytes([]byte{0, 1}))
	err := readUnencryptedWithRule(t, schema, []string{"PII"}, true, obj, dynamicpb.NewMessage(desc))
	if err == nil {
		t.Error("expected an error for a value too short to be ciphertext")
	} else {
		t.Logf("read: %v", err)
	}
}
