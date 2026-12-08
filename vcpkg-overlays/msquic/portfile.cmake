# Keep the shared-library and TLS choices of the vcpkg msquic port.
vcpkg_check_linkage(ONLY_DYNAMIC_LIBRARY)

vcpkg_from_github(
    OUT_SOURCE_PATH source
    REPO microsoft/msquic
    REF "v${VERSION}"
    SHA512 a192b0720bc3da55dda4725a380574e112192ae5b98750ffba05efb373f3493271dfcbf74011bdd8ee1616b5029772ff89b67a1a9a9dbcd4ac17ac391dd07878
    PATCHES export-shared-library.patch
)

# GitHub source archives omit the submodules. Use the revisions from v2.6.0.
set(tls schannel)
if("0-rtt" IN_LIST FEATURES)
    set(tls quictls)
    vcpkg_from_github(
        OUT_SOURCE_PATH quictls
        REPO quictls/openssl
        REF ff36838bb69801cad56823159a036977bcbe5c75
        SHA512 9cf52fbb0c6d88048a875569427c0982dffd2b861bf2299e64a4a088e17188b2b4a3d46472997a45e62acd5d3bb210ab8c0f1e84a3425de9b0ecba9bf96c4652
    )
    file(REMOVE_RECURSE "${source}/submodules/quictls")
    file(RENAME "${quictls}" "${source}/submodules/quictls")
    vcpkg_find_acquire_program(PERL)
    cmake_path(GET PERL PARENT_PATH perl_dir)
    vcpkg_add_to_path("${perl_dir}")
    if(VCPKG_HOST_IS_WINDOWS)
        vcpkg_find_acquire_program(JOM)
        cmake_path(GET JOM PARENT_PATH jom_dir)
        vcpkg_add_to_path("${jom_dir}")
        vcpkg_find_acquire_program(NASM)
        cmake_path(GET NASM PARENT_PATH nasm_dir)
        vcpkg_add_to_path("${nasm_dir}")
    endif()
endif()

if(VCPKG_TARGET_IS_WINDOWS)
    vcpkg_from_github(
        OUT_SOURCE_PATH xdp
        REPO microsoft/xdp-for-windows
        REF d372b52577a724e04fa4c06acb90bbfa4719fc25
        SHA512 a95c5c035ad623e6da2d5fcfd910e4d88dae352ff153b32e07f9b787d83fb6de2645e7c8eda61320569b5080a7c618020e566546841ce609acc5e034aae662c9
    )
    file(COPY "${xdp}/published/external" DESTINATION "${source}/submodules/xdp-for-windows/published")
endif()

string(COMPARE EQUAL "${VCPKG_CRT_LINKAGE}" "static" static_crt)
vcpkg_cmake_configure(
    SOURCE_PATH "${source}"
    OPTIONS
        -DQUIC_SOURCE_LINK=OFF
        -DQUIC_BUILD_SHARED=ON
        -DQUIC_TLS_LIB=${tls}
        -DQUIC_STATIC_LINK_CRT=${static_crt}
        -DQUIC_STATIC_LINK_PARTIAL_CRT=${static_crt}
        -DQUIC_UWP_BUILD=${VCPKG_TARGET_IS_UWP}
)
vcpkg_cmake_install()
vcpkg_cmake_config_fixup()
vcpkg_copy_pdbs()
file(REMOVE_RECURSE "${CURRENT_PACKAGES_DIR}/debug/include" "${CURRENT_PACKAGES_DIR}/debug/share")
vcpkg_install_copyright(FILE_LIST "${source}/LICENSE" "${source}/THIRD-PARTY-NOTICES")
