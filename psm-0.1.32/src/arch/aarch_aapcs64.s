#include "psm.h"
#include "gnu_stack_note.s"

#if defined(__ELF__) && defined(__ARM_FEATURE_BTI_DEFAULT)
/* The linker checks the property on every input, including hand-written assembly. */
.pushsection .note.gnu.property, "a", @note
.p2align 3
.long 4, 16, 5             /* namesz, descsz, NT_GNU_PROPERTY_TYPE_0 */
.asciz "GNU"
.long 0xc0000000, 4        /* GNU_PROPERTY_AARCH64_FEATURE_1_AND */
#if defined(__ARM_FEATURE_PAC_DEFAULT)
.long 3                    /* BTI | PAC */
#else
.long 1                    /* BTI */
#endif
.long 0                    /* padding */
.popsection
#define BTI_C hint #34
#else
#define BTI_C
#endif

.text

#if defined(CFG_TARGET_OS_darwin) || defined(CFG_TARGET_OS_macos) || defined(CFG_TARGET_OS_ios) || defined(CFG_TARGET_OS_tvos)

#define GLOBL(fnname) .globl _##fnname
#define TYPE(fnname)
#define FUNCTION(fnname) _##fnname
#define END_FUNCTION(fnname)

#elif defined(CFG_TARGET_OS_windows)

#define GLOBL(fnname) .globl fnname
#define TYPE(fnname)
#define FUNCTION(fnname) fnname
#define END_FUNCTION(fnname)

#else

#define GLOBL(fnname) .globl fnname
#define TYPE(fnname) .type fnname,@function
#define FUNCTION(fnname) fnname
#define END_FUNCTION(fnname) .size fnname,.-fnname

#endif


GLOBL(rust_psm_stack_direction)
.p2align 2
TYPE(rust_psm_stack_direction)
FUNCTION(rust_psm_stack_direction):
/* extern "C" fn() -> u8 */
.cfi_startproc
    BTI_C
    orr w0, wzr, #STACK_DIRECTION_DESCENDING
    ret
END_FUNCTION(rust_psm_stack_direction)
.cfi_endproc


GLOBL(rust_psm_stack_pointer)
.p2align 2
TYPE(rust_psm_stack_pointer)
FUNCTION(rust_psm_stack_pointer):
/* extern "C" fn() -> *mut u8 */
.cfi_startproc
    BTI_C
    mov x0, sp
    ret
END_FUNCTION(rust_psm_stack_pointer)
.cfi_endproc


GLOBL(rust_psm_replace_stack)
.p2align 2
TYPE(rust_psm_replace_stack)
FUNCTION(rust_psm_replace_stack):
/* extern "C" fn(r0: usize, r1: extern "C" fn(usize), r2: *mut u8) */
.cfi_startproc
    BTI_C
/* Use IP0 so the indirect tail call can land on a BTI c instruction. */
    mov x16, x1
    mov sp, x2
    br x16
END_FUNCTION(rust_psm_replace_stack)
.cfi_endproc


GLOBL(rust_psm_on_stack)
.p2align 2
TYPE(rust_psm_on_stack)
FUNCTION(rust_psm_on_stack):
/* extern "C" fn(r0: usize, r1: usize, r2: extern "C" fn(usize, usize), r3: *mut u8) */
.cfi_startproc
#if defined(__ELF__) && defined(__ARM_FEATURE_PAC_DEFAULT)
    hint #25 /* paciasp also serves as the landing pad */
    .cfi_negate_ra_state
#else
    BTI_C
#endif
    stp x29, x30, [sp, #-16]!
    .cfi_def_cfa sp, 16
    mov x29, sp
    .cfi_def_cfa x29, 16
    .cfi_offset x29, -16
    .cfi_offset x30, -8
    mov sp, x3
    blr x2
    mov sp, x29
    .cfi_def_cfa sp, 16
    ldp x29, x30, [sp], #16
    .cfi_def_cfa sp, 0
    .cfi_restore x29
    .cfi_restore x30
#if defined(__ELF__) && defined(__ARM_FEATURE_PAC_DEFAULT)
    hint #29 /* autiasp after restoring the original stack pointer */
    .cfi_negate_ra_state
#endif
    ret
END_FUNCTION(rust_psm_on_stack)
.cfi_endproc
