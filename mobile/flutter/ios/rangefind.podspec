Pod::Spec.new do |s|
  s.name = 'rangefind'
  s.version = '1.4.0'
  s.summary = 'Flutter bindings for the native Rangefind search engine.'
  s.homepage = 'https://github.com/xjodoin/rangefind'
  s.license = { :type => 'MIT' }
  s.author = 'Rangefind'
  s.source = { :path => '.' }
  s.platform = :ios, '15.0'
  s.static_framework = true
  s.vendored_frameworks = 'rangefind/RangefindNative.xcframework'
  s.source_files = 'rangefind/Sources/rangefind/**/*.{h,c}'
  s.public_header_files = 'rangefind/Sources/rangefind/include/*.h'
  s.frameworks = 'Security', 'SystemConfiguration'
  s.dependency 'Flutter'
  # DynamicLibrary.process resolves the symbols from the final executable.
  roots = %w[rfm_version rfm_new rfm_next_request_id rfm_request_bytes rfm_free_bytes rfm_cancel rfm_request rfm_free rfm_close].map { |f| "-Wl,-u,_#{f}" }
  s.user_target_xcconfig = {
    'OTHER_LDFLAGS' => (['$(inherited)', '-Wl,-export_dynamic'] + roots).join(' '),
    'STRIP_STYLE' => 'non-global'
  }
end
