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

package encryption

import (
	"fmt"
	"reflect"

	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const variantTypeName = "confluent.type.Variant"

// RegisterFieldExecutorWithClock registers the encryption rule executor with a given clock
func RegisterFieldExecutorWithClock(c Clock) *FieldEncryptionExecutor {
	f := NewFieldExecutorWithClock(c)
	serde.RegisterRuleExecutor(f)
	return f
}

// NewFieldExecutor creates a new encryption rule executor
func NewFieldExecutor() serde.RuleExecutor {
	c := clock{}
	return NewFieldExecutorWithClock(&c)
}

// NewFieldExecutorWithClock creates a new encryption rule executor with a given clock
func NewFieldExecutorWithClock(c Clock) *FieldEncryptionExecutor {
	a := &serde.AbstractFieldRuleExecutor{}
	f := &FieldEncryptionExecutor{*a, *NewExecutorWithClock(c)}
	f.FieldRuleExecutor = f
	return f
}

// FieldEncryptionExecutor is a field encryption executor
type FieldEncryptionExecutor struct {
	serde.AbstractFieldRuleExecutor
	Executor Executor
}

// Configure configures the executor
func (f *FieldEncryptionExecutor) Configure(clientConfig *schemaregistry.Config, config map[string]string) error {
	return f.Executor.Configure(clientConfig, config)
}

// Type returns the type of the executor
func (f *FieldEncryptionExecutor) Type() string {
	return "ENCRYPT"
}

// NewTransform creates a new transform
func (f *FieldEncryptionExecutor) NewTransform(ctx serde.RuleContext) (serde.FieldTransform, error) {
	executorTransform, err := f.Executor.NewTransform(ctx)
	if err != nil {
		return nil, err
	}
	transform := FieldEncryptionExecutorTransform{
		ExecutorTransform: *executorTransform,
	}
	return &transform, nil
}

// Close closes the executor
func (f *FieldEncryptionExecutor) Close() error {
	return f.Executor.Close()
}

// FieldEncryptionExecutorTransform is a field encryption executor transform
type FieldEncryptionExecutorTransform struct {
	ExecutorTransform ExecutorTransform
}

// Transform transforms the field value using the rule
func (f *FieldEncryptionExecutorTransform) Transform(ctx serde.RuleContext, fieldCtx serde.FieldContext, fieldValue interface{}) (interface{}, error) {
	if fieldCtx.Type == serde.TypeRecord && fieldValue != nil {
		if result, ok, err := f.transformVariant(ctx, fieldValue); ok {
			return result, err
		}
	}
	return f.ExecutorTransform.Transform(ctx, fieldCtx.Type, fieldValue)
}

// transformVariant encrypts or decrypts a variant's metadata and value as two bytes fields
// and rebuilds the variant in the shape it came in. ok is false for any other value.
func (f *FieldEncryptionExecutorTransform) transformVariant(ctx serde.RuleContext,
	fieldValue interface{}) (result interface{}, ok bool, err error) {
	switch v := fieldValue.(type) {
	case proto.Message:
		m := v.ProtoReflect()
		desc := m.Descriptor()
		if string(desc.FullName()) != variantTypeName {
			return nil, false, nil
		}
		mdFd, valFd := desc.Fields().ByName("metadata"), desc.Fields().ByName("value")
		if mdFd == nil || valFd == nil || mdFd.Kind() != protoreflect.BytesKind ||
			valFd.Kind() != protoreflect.BytesKind {
			return nil, false, nil
		}
		md, val, err := f.transformVariantParts(ctx, m.Get(mdFd).Bytes(), m.Get(valFd).Bytes())
		if err != nil {
			return nil, true, err
		}
		out := proto.Clone(v).ProtoReflect()
		out.Set(mdFd, protoreflect.ValueOfBytes(md))
		out.Set(valFd, protoreflect.ValueOfBytes(val))
		return out.Interface(), true, nil
	case map[string]interface{}:
		mdIn, mdOk := v["metadata"].([]byte)
		valIn, valOk := v["value"].([]byte)
		if !mdOk || !valOk {
			return nil, false, nil
		}
		md, val, err := f.transformVariantParts(ctx, mdIn, valIn)
		if err != nil {
			return nil, true, err
		}
		out := make(map[string]interface{}, len(v))
		for k, e := range v {
			out[k] = e
		}
		out["metadata"] = md
		out["value"] = val
		return out, true, nil
	}
	rv := reflect.ValueOf(fieldValue)
	if rv.Kind() != reflect.Struct {
		return nil, false, nil
	}
	// A struct, as an Avro serde decodes into: fields named by their avro tag.
	out := reflect.New(rv.Type()).Elem()
	out.Set(rv)
	mdField, valField := variantStructField(out, "metadata"), variantStructField(out, "value")
	if !mdField.IsValid() || !valField.IsValid() {
		return nil, false, nil
	}
	md, val, err := f.transformVariantParts(ctx, mdField.Bytes(), valField.Bytes())
	if err != nil {
		return nil, true, err
	}
	mdField.SetBytes(md)
	valField.SetBytes(val)
	return out.Interface(), true, nil
}

// variantStructField returns the settable []byte field with the given avro name, or the
// invalid Value.
func variantStructField(v reflect.Value, name string) reflect.Value {
	for i := 0; i < v.NumField(); i++ {
		structField := v.Type().Field(i)
		fieldName := structField.Name
		if tag, ok := structField.Tag.Lookup("avro"); ok {
			fieldName = tag
		}
		field := v.Field(i)
		if fieldName == name && field.CanSet() && field.Kind() == reflect.Slice &&
			field.Type().Elem().Kind() == reflect.Uint8 {
			return field
		}
	}
	return reflect.Value{}
}

// transformVariantParts transforms a variant's metadata and value each as a bytes field.
func (f *FieldEncryptionExecutorTransform) transformVariantParts(ctx serde.RuleContext,
	metadata []byte, value []byte) ([]byte, []byte, error) {
	md, err := f.transformBytes(ctx, metadata)
	if err != nil {
		return nil, nil, err
	}
	val, err := f.transformBytes(ctx, value)
	if err != nil {
		return nil, nil, err
	}
	return md, val, nil
}

func (f *FieldEncryptionExecutorTransform) transformBytes(ctx serde.RuleContext,
	b []byte) ([]byte, error) {
	if b == nil && ctx.RuleMode == schemaregistry.Write {
		// Empty bytes are encrypted too; on read a nil part was never encrypted and passes.
		b = []byte{}
	}
	result, err := f.ExecutorTransform.Transform(ctx, serde.TypeBytes, b)
	if err != nil {
		return nil, err
	}
	out, ok := result.([]byte)
	if !ok {
		return nil, fmt.Errorf("expected bytes, got %T", result)
	}
	return out, nil
}
