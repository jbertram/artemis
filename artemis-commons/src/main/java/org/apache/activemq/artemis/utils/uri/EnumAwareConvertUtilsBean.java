/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.artemis.utils.uri;

import org.apache.commons.beanutils2.ConvertUtilsBean;
import org.apache.commons.beanutils2.Converter;

/**
 * A {@link ConvertUtilsBean} which converts a {@code String} to any enum type via {@link Enum#valueOf}.
 * <p>
 * Commons BeanUtils 1.x fell back to the converter registered for {@code String.class} when no converter was
 * registered for the target type, which is how enum properties used to be populated. BeanUtils 2.x removed that
 * fallback and leaves the value unconverted instead, so the setter is then invoked with a {@code String} and fails
 * with an argument type mismatch. Looking up a converter for enum types restores the previous behaviour.
 */
public class EnumAwareConvertUtilsBean extends ConvertUtilsBean {

   @Override
   public <T> Converter<T> lookup(Class<?> sourceType, Class<T> targetType) {
      Converter<T> converter = super.lookup(sourceType, targetType);
      return converter != null ? converter : enumConverter(targetType);
   }

   @Override
   public <T> Converter<T> lookup(Class<T> clazz) {
      Converter<T> converter = super.lookup(clazz);
      return converter != null ? converter : enumConverter(clazz);
   }

   private <T> Converter<T> enumConverter(Class<T> clazz) {
      if (clazz == null || !clazz.isEnum()) {
         return null;
      }
      return new Converter<>() {
         @SuppressWarnings({"unchecked", "rawtypes"})
         @Override
         public <R> R convert(Class<R> type, Object value) {
            return (R) Enum.valueOf((Class<Enum>) type, String.valueOf(value));
         }
      };
   }
}
