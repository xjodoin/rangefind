//! JNI surface for dev.rangefind.mobile.NativeBindings. Java strings use
//! modified UTF-8, so both conversions go through jni's string helpers.
use jni::{
    objects::{JObject, JString},
    sys::{jlong, jstring},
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
    // JNI may already have a more precise exception (including OOM).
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
pub extern "system" fn Java_dev_rangefind_mobile_NativeBindings_request(
    env: JNIEnv<'_>,
    _: JObject<'_>,
    handle: jlong,
    json: JString<'_>,
) -> jstring {
    invoke(env, |env| {
        let input: String = env.get_string(&json)?.into();
        let output = crate::request(handle as u64, &input);
        Ok(env.new_string(output)?.into_raw())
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
) -> jni::sys::jint {
    crate::rfm_version() as jni::sys::jint
}
