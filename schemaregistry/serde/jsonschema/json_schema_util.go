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

package jsonschema

import (
	"encoding/json"
	"fmt"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde"
	jsonschema2 "github.com/santhosh-tekuri/jsonschema/v5"
	"reflect"
	"strings"
)

func transform(ctx serde.RuleContext, schema *jsonschema2.Schema, path string, msg *reflect.Value,
	fieldTransform serde.FieldTransform) (*reflect.Value, error) {
	if msg == nil || (msg.Kind() == reflect.Pointer && msg.IsNil()) || schema == nil {
		return msg, nil
	}
	// A nil map or slice marshals to null, so it passes as a null does.
	if val := deref(msg); (val.Kind() == reflect.Map || val.Kind() == reflect.Slice) && val.IsNil() {
		return msg, nil
	}
	fieldCtx := ctx.CurrentField()
	if fieldCtx != nil {
		fieldCtx.Type = typeOf(schema, msg)
	}
	if len(schema.Types) > 1 {
		// Narrow to the type the value actually matches, on a shallow copy: the compiled
		// schema is cached and shared across serializations, so mutating it - even
		// temporarily - races with concurrent use. Same as the validation walk.
		subschema, err := matchSubtype(schema, msg)
		if err != nil {
			return nil, err
		}
		if subschema != nil {
			return transform(ctx, subschema, path, msg, fieldTransform)
		}
	}
	if len(schema.AllOf) > 0 || len(schema.AnyOf) > 0 || len(schema.OneOf) > 0 {
		// The node's own items or properties, walked below, are concrete too, but only for a
		// value they apply to: an array for items, an object for properties.
		kind := deref(msg).Kind()
		ownTyped := (hasItemSchema(schema) && kind == reflect.Slice) ||
			(len(schema.Properties) > 0 && (kind == reflect.Map || kind == reflect.Struct))
		if len(schema.AllOf) > 0 {
			// A conjunct that declares nothing to walk is skipped when another is concrete, unless
			// an explicit {} can be reached inside it; a direct {} only beside a concrete conjunct.
			typed := false
			for _, subschema := range schema.AllOf {
				if isConcrete(resolveRefs(subschema)) {
					typed = true
					break
				}
			}
			for _, subschema := range schema.AllOf {
				if r := resolveRefs(subschema); !isConcrete(r) &&
					((isEmptySchema(r) && typed) ||
						(!reachesEmptySchema(r) && (typed || ownTyped))) {
					continue
				}
				result, err := transform(ctx, subschema, path, msg, fieldTransform)
				if err != nil {
					return nil, err
				}
				msg = result
			}
		} else if len(schema.OneOf) > 0 {
			for _, subschema := range schema.OneOf {
				valid, err := validate(subschema, deref(msg))
				if err != nil {
					return nil, err
				}
				if valid {
					if ownTyped && !isConcrete(resolveRefs(subschema)) &&
						!reachesEmptySchema(subschema) {
						break
					}
					result, err := transform(ctx, subschema, path, msg, fieldTransform)
					if err != nil {
						return nil, err
					}
					msg = result
					break
				}
			}
		} else { // AnyOf
			// A valid branch that is not concrete is skipped when another valid branch is, as
			// the JVM client does; one reaching an explicit {} is still walked, and rejected.
			typed, err := hasConcreteValidBranch(schema.AnyOf, msg)
			if err != nil {
				return nil, err
			}
			typed = typed || ownTyped
			for _, subschema := range schema.AnyOf {
				valid, err := validate(subschema, deref(msg))
				if err != nil {
					return nil, err
				}
				if valid && typed && !isConcrete(resolveRefs(subschema)) &&
					!reachesEmptySchema(subschema) {
					continue
				}
				if valid {
					result, err := transform(ctx, subschema, path, msg, fieldTransform)
					if err != nil {
						return nil, err
					}
					msg = result
				}
			}
		}
		// Also visit sibling properties/items at this level
		// (siblings to allOf/anyOf/oneOf).
		if len(schema.Properties) > 0 {
			result, err := transformProperties(ctx, schema, path, msg, fieldTransform)
			if err != nil {
				return nil, err
			}
			msg = result
		}
		if hasItemSchema(schema) {
			result, err := transformArray(ctx, msg, schema, path, fieldTransform)
			if err != nil {
				return nil, err
			}
			msg = result
		}
		return msg, nil
	}
	if isTuple(schema) {
		// A tuple is not walked: a rule gets it whole, typed as an array.
		val := deref(msg)
		if val.Kind() != reflect.Slice || val.Len() == 0 {
			return msg, nil
		}
		if fieldCtx != nil {
			fieldCtx.Type = serde.TypeArray
		}
		return transformLeaf(ctx, fieldCtx, msg, fieldTransform)
	}
	// An array with no item schema is walked too, its elements untyped, unless a $ref beside
	// the type, followed below, may declare its items.
	if hasItemSchema(schema) || (getType(schema) == serde.TypeArray && schema.Ref == nil) {
		return transformArray(ctx, msg, schema, path, fieldTransform)
	}
	if schema.Ref != nil {
		return transform(ctx, schema.Ref, path, msg, fieldTransform)
	}
	typ := typeOf(schema, msg)
	switch typ {
	case serde.TypeRecord:
		val := deref(msg)
		if val.Kind() != reflect.Struct && val.Kind() != reflect.Map {
			return nil, fmt.Errorf("message of kind %s is not a struct or map", val.Kind())
		}
		return transformProperties(ctx, schema, path, msg, fieldTransform)
	case serde.TypeMap:
		// No property is declared to walk, so a rule gets the object whole.
		val := deref(msg)
		if !val.IsValid() || (val.Kind() == reflect.Map && val.Len() == 0) {
			return msg, nil
		}
		return transformLeaf(ctx, fieldCtx, msg, fieldTransform)
	case serde.TypeEnum, serde.TypeString, serde.TypeInt, serde.TypeDouble, serde.TypeBoolean:
		return transformLeaf(ctx, fieldCtx, msg, fieldTransform)
	// An untyped schema lands here, so an executor can reject it.
	case serde.TypeAny:
		if !deref(msg).IsValid() {
			// A null variant has nothing to transform.
			return msg, nil
		}
		return transformLeaf(ctx, fieldCtx, msg, fieldTransform)
	default:
		return msg, nil
	}
}

// transformLeaf hands the value to the field transform when the field's tags match the rule.
// The root message, which has no field context, is never handed over.
func transformLeaf(ctx serde.RuleContext, fieldCtx *serde.FieldContext, msg *reflect.Value,
	fieldTransform serde.FieldTransform) (*reflect.Value, error) {
	if fieldCtx == nil {
		return msg, nil
	}
	ruleTags := ctx.Rule.Tags
	if len(ruleTags) != 0 && disjoint(ruleTags, fieldCtx.Tags) {
		return msg, nil
	}
	newVal, err := fieldTransform.Transform(ctx, *fieldCtx, deref(msg).Interface())
	if err != nil {
		return nil, err
	}
	result := reflect.ValueOf(newVal)
	return &result, nil
}

func fieldByNames(value *reflect.Value) map[string]*reflect.Value {
	fieldByNames := make(map[string]*reflect.Value, value.NumField())
	for i := 0; i < value.NumField(); i++ {
		field := value.Field(i)
		structField := value.Type().Field(i)
		fieldName := structField.Name
		if tag, ok := structField.Tag.Lookup("json"); ok {
			// A json tag carries options after the name, e.g. `json:"age,omitempty"`, so
			// index by the encoded name; otherwise schema properties never line up with
			// the struct fields. Mirrors schemaFieldName on the CEL side.
			if name := strings.Split(tag, ",")[0]; name != "" && name != "-" {
				fieldName = name
			}
		}
		fieldByNames[fieldName] = &field
	}
	return fieldByNames
}

func transformProperties(ctx serde.RuleContext, schema *jsonschema2.Schema, path string, msg *reflect.Value,
	fieldTransform serde.FieldTransform) (*reflect.Value, error) {
	val := deref(msg)
	switch val.Kind() {
	case reflect.Struct:
		fieldByNames := fieldByNames(val)
		for propName, propSchema := range schema.Properties {
			structField, ok := fieldByNames[propName]
			if !ok {
				continue
			}
			if err := transformField(ctx, path, propName, structField, val, propSchema, fieldTransform); err != nil {
				return nil, err
			}
		}
	case reflect.Map:
		for propName, propSchema := range schema.Properties {
			key, ok := serde.MapKeyForName(*val, propName)
			if !ok {
				continue
			}
			mapField := val.MapIndex(key)
			if !mapField.IsValid() {
				continue
			}
			if err := transformField(ctx, path, propName, &mapField, val, propSchema, fieldTransform); err != nil {
				return nil, err
			}
		}
	}
	return msg, nil
}

func transformField(ctx serde.RuleContext, path string, propName string, structField *reflect.Value, val *reflect.Value,
	propSchema *jsonschema2.Schema, fieldTransform serde.FieldTransform) error {
	fullName := path + "." + propName
	defer ctx.LeaveField()
	typ := typeOf(propSchema, structField)
	if propSchema.Ref != nil && isEmptySchema(resolveRefs(propSchema)) {
		// A $ref to {} is entered as ANY, so like a plain {} it can take the enclosing tags.
		typ = serde.TypeAny
	}
	ctx.EnterField(val.Interface(), fullName, propName, typ, getInlineTags(propSchema), nil)
	newVal, err := transform(ctx, propSchema, fullName, structField, fieldTransform)
	if err != nil {
		return err
	}
	if ctx.Rule.Kind == "CONDITION" {
		newBool := deref(newVal)
		if newBool.Kind() == reflect.Bool && !newBool.Bool() {
			return serde.RuleConditionErr{
				Rule: ctx.Rule,
			}
		}
	} else {
		if val.Kind() == reflect.Struct {
			err = setField(structField, newVal)
			if err != nil {
				return err
			}
		} else if val.Kind() == reflect.Map {
			if key, ok := serde.MapKeyForName(*val, propName); ok {
				val.SetMapIndex(key, *newVal)
			}
		}
	}
	return nil
}

func transformArray(ctx serde.RuleContext, msg *reflect.Value, sch *jsonschema2.Schema, path string,
	fieldTransform serde.FieldTransform) (*reflect.Value, error) {
	val := deref(msg)
	if val.Kind() != reflect.Slice {
		return msg, nil
	}
	itemSchema := itemSchemaAt(sch)
	for i := 0; i < val.Len(); i++ {
		item := val.Index(i)
		newVal, err := transform(ctx, itemSchema, path, &item, fieldTransform)
		if err != nil {
			return nil, err
		}
		item.Set(*newVal)
	}
	return msg, nil
}

func isModernJSONSchema(draft *jsonschema2.Draft) bool {
	u := draft.URL()
	return u == "https://json-schema.org/draft/2020-12/schema" ||
		u == "https://json-schema.org/draft/2019-09/schema"
}

func getType(schema *jsonschema2.Schema) serde.FieldType {
	if isUntyped(schema) {
		return serde.TypeAny
	}
	types := schema.Types
	// An enumeration is typed by its values, and JSON Schema does not require it to declare a
	// type as well - {"enum": ["a", "b"]} is the ordinary form. Checked before the typeless
	// case so that form is not read as a typeless node: the JVM client answers ENUM for it,
	// and ENUM is not primitive, so a field rule that would otherwise be charged against it
	// is skipped there and has to be here too.
	if len(schema.Constant) > 0 || len(schema.Enum) > 0 {
		return serde.TypeEnum
	}
	if len(types) == 0 {
		if len(schema.Properties) > 0 {
			return serde.TypeRecord
		}
		return serde.TypeNull
	}
	if len(types) > 1 || len(schema.AllOf) > 0 || len(schema.AnyOf) > 0 || len(schema.OneOf) > 0 {
		return serde.TypeCombined
	}
	typ := types[0]
	switch typ {
	case "object":
		if len(schema.Properties) == 0 {
			return serde.TypeMap
		}
		return serde.TypeRecord
	case "array":
		return serde.TypeArray
	case "string":
		return serde.TypeString
	// The JSON Schema keyword is "integer"; "int" is not a JSON Schema type, and mapping
	// only that left every integer field typed NULL - which the transform walk skips, so
	// no rule ever reached an integer field even though the validation walk visits it.
	case "integer":
		return serde.TypeInt
	case "number":
		return serde.TypeDouble
	case "boolean":
		return serde.TypeBoolean
	case "null":
		return serde.TypeNull
	default:
		return serde.TypeNull
	}
}

// typeOf is getType, except that an untyped schema with a string keyword types a string value
// as a string, as the JVM client does; any other value stays untyped.
func typeOf(schema *jsonschema2.Schema, msg *reflect.Value) serde.FieldType {
	typ := getType(schema)
	if typ == serde.TypeAny && hasStringKeyword(schema) {
		if val := deref(msg); val.IsValid() && val.Kind() == reflect.String {
			return serde.TypeString
		}
	}
	return typ
}

func hasStringKeyword(s *jsonschema2.Schema) bool {
	return s.Always == nil && (s.MinLength != -1 || s.MaxLength != -1 || s.Pattern != nil || s.Format != "")
}

func hasConcreteValidBranch(branches []*jsonschema2.Schema, msg *reflect.Value) (bool, error) {
	for _, branch := range branches {
		if !isConcrete(resolveRefs(branch)) {
			continue
		}
		valid, err := validate(branch, deref(msg))
		if err != nil || valid {
			return valid, err
		}
	}
	return false, nil
}

// isEmptySchema reports whether the schema accepts any value: true, or {} carrying nothing
// but annotations and extensions such as tags.
func isEmptySchema(s *jsonschema2.Schema) bool {
	if s.Always != nil {
		return *s.Always
	}
	return s.Format == "" && s.Ref == nil && s.RecursiveRef == nil && s.DynamicRef == nil &&
		len(s.Types) == 0 && s.Constant == nil && s.Enum == nil && s.Not == nil &&
		len(s.AllOf) == 0 && len(s.AnyOf) == 0 && len(s.OneOf) == 0 && s.If == nil &&
		s.MinProperties == -1 && s.MaxProperties == -1 && len(s.Required) == 0 &&
		len(s.Properties) == 0 && s.PropertyNames == nil && len(s.PatternProperties) == 0 &&
		s.AdditionalProperties == nil && len(s.Dependencies) == 0 &&
		len(s.DependentRequired) == 0 && len(s.DependentSchemas) == 0 &&
		s.UnevaluatedProperties == nil &&
		s.MinItems == -1 && s.MaxItems == -1 && !s.UniqueItems && s.Items == nil &&
		s.AdditionalItems == nil && len(s.PrefixItems) == 0 && s.Items2020 == nil &&
		s.Contains == nil && s.UnevaluatedItems == nil &&
		s.MinLength == -1 && s.MaxLength == -1 && s.Pattern == nil &&
		s.ContentEncoding == "" && s.ContentMediaType == "" && s.ContentSchema == nil &&
		s.Minimum == nil && s.ExclusiveMinimum == nil && s.Maximum == nil &&
		s.ExclusiveMaximum == nil && s.MultipleOf == nil
}

// reachesEmptySchema reports whether an explicit {} or true can be reached from the schema
// through $ref and nested allOf, anyOf and oneOf.
func reachesEmptySchema(s *jsonschema2.Schema) bool {
	return reachesEmptySeen(s, make(map[*jsonschema2.Schema]bool))
}

func reachesEmptySeen(s *jsonschema2.Schema, seen map[*jsonschema2.Schema]bool) bool {
	s = resolveRefs(s)
	if isEmptySchema(s) {
		return true
	}
	// seen stops a schema referring to itself.
	if seen[s] {
		return false
	}
	seen[s] = true
	for _, parts := range [][]*jsonschema2.Schema{s.AllOf, s.AnyOf, s.OneOf} {
		for _, part := range parts {
			if reachesEmptySeen(part, seen) {
				return true
			}
		}
	}
	return false
}

// isUntyped reports whether the schema accepts a value of any type to the walk: true, or a
// schema with no type and nothing the walk follows or types by. Value-only constraints such as
// minLength or required do not give it a type.
func isUntyped(s *jsonschema2.Schema) bool {
	if s.Always != nil {
		return *s.Always
	}
	return len(s.Types) == 0 && s.Ref == nil && len(s.AllOf) == 0 && len(s.AnyOf) == 0 &&
		len(s.OneOf) == 0 && s.Not == nil && s.If == nil && s.Constant == nil && s.Enum == nil &&
		len(s.Properties) == 0 && !hasItems(s)
}

// hasItems reports whether the schema declares an item schema, for all items or a tuple.
// Only the fields of the schema's own draft are set, so they are read by presence.
func hasItems(s *jsonschema2.Schema) bool {
	return hasItemSchema(s) || isTuple(s)
}

// hasItemSchema reports whether the schema declares one schema for all of an array's items.
func hasItemSchema(s *jsonschema2.Schema) bool {
	if isTuple(s) {
		return false
	}
	_, ok := s.Items.(*jsonschema2.Schema)
	return s.Items2020 != nil || ok
}

// isTuple reports whether the schema is a tuple: prefixItems, or a draft-07 list of items.
func isTuple(s *jsonschema2.Schema) bool {
	_, list := s.Items.([]*jsonschema2.Schema)
	return len(s.PrefixItems) > 0 || list
}

// itemSchemaAt returns the schema of an array's elements, or an untyped one when it declares
// none. A tuple is never walked, so additionalItems is not consulted.
func itemSchemaAt(s *jsonschema2.Schema) *jsonschema2.Schema {
	if s.Items2020 != nil {
		return s.Items2020
	}
	if items, ok := s.Items.(*jsonschema2.Schema); ok {
		return items
	}
	return untypedSchema(s)
}

// untypedSchema is a true schema of the same draft, for an element no schema describes.
func untypedSchema(s *jsonschema2.Schema) *jsonschema2.Schema {
	always := true
	return &jsonschema2.Schema{Draft: s.Draft, Always: &always, MinProperties: -1,
		MaxProperties: -1, MinItems: -1, MaxItems: -1, MinContains: 1, MaxContains: -1,
		MinLength: -1, MaxLength: -1}
}

// resolveRefs follows $ref until it reaches a schema that is not a reference, or a cycle.
func resolveRefs(s *jsonschema2.Schema) *jsonschema2.Schema {
	seen := make(map[*jsonschema2.Schema]bool)
	for s.Ref != nil && !seen[s] {
		seen[s] = true
		s = s.Ref
	}
	return s
}

// isConcrete reports whether the transform walk transforms a value against this schema,
// rather than passing over it as it does a not, conditional, false or untyped schema, or
// having nothing in it to walk, as with an array with no items or an object with no properties.
func isConcrete(s *jsonschema2.Schema) bool {
	return isConcreteSeen(s, make(map[*jsonschema2.Schema]bool))
}

func isConcreteSeen(s *jsonschema2.Schema, seen map[*jsonschema2.Schema]bool) bool {
	if s.Ref != nil || s.Always != nil || isUntyped(s) {
		return false
	}
	if typ := getType(s); typ == serde.TypeMap || isTuple(s) ||
		(typ == serde.TypeArray && !hasItemSchema(s)) {
		return false
	}
	if len(s.Types) > 0 || len(s.Constant) > 0 || len(s.Enum) > 0 || len(s.Properties) > 0 ||
		hasItemSchema(s) {
		return true
	}
	// Only combined: concrete when one of its parts is. seen stops a schema referring to itself.
	if seen[s] {
		return false
	}
	seen[s] = true
	for _, parts := range [][]*jsonschema2.Schema{s.AllOf, s.AnyOf, s.OneOf} {
		for _, part := range parts {
			if isConcreteSeen(resolveRefs(part), seen) {
				return true
			}
		}
	}
	return false
}

func getInlineTags(schema *jsonschema2.Schema) []string {
	ext, ok := schema.Extensions["confluent:tags"]
	if !ok {
		return nil
	}
	return ext.(tagsSchema)
}

func disjoint(slice1 []string, map1 map[string]bool) bool {
	for _, v := range slice1 {
		if map1[v] {
			return false
		}
	}
	return true
}

func getField(msg *reflect.Value, name string) (*reflect.Value, error) {
	if msg.Kind() != reflect.Struct {
		return nil, fmt.Errorf("message is not a struct")
	}
	fieldVal := msg.FieldByName(name)
	return &fieldVal, nil
}

// See https://stackoverflow.com/questions/64138199/how-to-set-a-struct-member-that-is-a-pointer-to-an-arbitrary-value-using-reflect
func setField(field *reflect.Value, value *reflect.Value) error {
	if !field.CanSet() {
		return fmt.Errorf("cannot assign to the given field")
	}
	if field.Kind() == reflect.Pointer && value.Kind() != reflect.Pointer {
		x := reflect.New(field.Type().Elem())
		x.Elem().Set(*value)
		field.Set(x)
	} else {
		field.Set(*value)
	}
	return nil
}

func validate(schema *jsonschema2.Schema, msg *reflect.Value) (bool, error) {
	var obj interface{}
	if msg.IsValid() && msg.CanInterface() {
		raw, err := json.Marshal(msg.Interface())
		if err != nil {
			return false, err
		}
		// Need to unmarshal to pure interface
		err = json.Unmarshal(raw, &obj)
		if err != nil {
			return false, err
		}
	}
	err := schema.Validate(obj)
	if err != nil {
		return false, nil
	}
	return true, nil
}

// deref unwraps every pointer and interface layer, not just one. A value read out of a
// map[string]interface{} arrives as an interface, so a nested record held as a pointer
// needs two unwraps to reach the struct; stopping at one leaves a reflect.Pointer, which
// every caller's Kind check rejects, and the record's fields are never walked.
//
// Terminates on nil without a guard: Elem() of a nil pointer or nil interface is the zero
// Value, whose Kind is Invalid.
func deref(val *reflect.Value) *reflect.Value {
	v := *val
	for v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface {
		v = v.Elem()
	}
	return &v
}
