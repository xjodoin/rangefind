//! JNI ABI v2 surface for dev.rangefind.mobile.NativeBindings.
//! Prefers raw UTF-8 `ByteArray` entry points to eliminate Java Modified UTF-8
//! transcoding and extra string copies.
use jni::{
    objects::{JByteArray, JObject, JString},
    sys::{jbyteArray, jint, jlong, jstring},
    JNIEnv,
};
use std::panic::{catch_unwind, AssertUnwindSafe};

fn invoke<T: Default>(
    mut env: JNIEnv<'_>,
    call: impl FnOnce(&mut JNIEnv<'_>) -> jni::errors::Result<T>,
) -> T {
    let error = match catch_unwind(AssertUnwindSafe(|| call(&mut env))) {
        Ok(Ok(value)) => return value,
        Ok(Err(error)) => error.to_string(),
        Err(_) => "Rangefind native call failed".to_owned(),
    };
    if matches!(env.exception_check(), Ok(false)) {
        let _ = env.throw_new("java/lang/IllegalStateException", error);
    }
    T::default()
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_rangefind_mobile_NativeBindings_create(
    env: JNIEnv<'_>,
    _: JObject<'_>,
) -> jlong {
    invoke(env, |_| Ok(crate::new_session() as jlong))
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_rangefind_mobile_NativeBindings_nextRequestId(
    _: JNIEnv<'_>,
    _: JObject<'_>,
) -> jlong {
    crate::next_request_id() as jlong
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_rangefind_mobile_NativeBindings_requestBytes(
    env: JNIEnv<'_>,
    _: JObject<'_>,
    handle: jlong,
    input: JByteArray<'_>,
    request_id: jlong,
) -> jbyteArray {
    invoke(env, |env| {
        let bytes = env.convert_byte_array(&input)?;
        let output = crate::request_bytes(handle as u64, &bytes, request_id as u64);
        Ok(env.byte_array_from_slice(&output)?.into_raw())
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_rangefind_mobile_NativeBindings_cancel(
    env: JNIEnv<'_>,
    _: JObject<'_>,
    handle: jlong,
    request_id: jlong,
) {
    invoke(env, |_| {
        crate::cancel(handle as u64, request_id as u64);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_rangefind_mobile_NativeBindings_request(
    env: JNIEnv<'_>,
    _: JObject<'_>,
    handle: jlong,
    json: JString<'_>,
) -> jstring {
    invoke(env, |env| {
        let input: String = env.get_string(&json)?.into();
        let output = crate::request_bytes(handle as u64, input.as_bytes(), 0);
        let text = String::from_utf8(output)
            .unwrap_or_else(|_| r#"{"ok":false,"error":"Invalid UTF-8 output"}"#.to_owned());
        Ok(env.new_string(text)?.into_raw())
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_rangefind_mobile_NativeBindings_close(
    env: JNIEnv<'_>,
    _: JObject<'_>,
    handle: jlong,
) {
    invoke(env, |_| {
        crate::close(handle as u64);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_rangefind_mobile_NativeBindings_version(
    _: JNIEnv<'_>,
    _: JObject<'_>,
) -> jint {
    crate::rfm_version() as jint
}
