use std::ffi::c_void;
use std::ptr;

#[cfg(windows)]
mod win32 {
    use std::ffi::c_void;
    use std::sync::Once;

    pub type HWND = *mut c_void;
    pub type HINSTANCE = *mut c_void;
    pub type HBRUSH = *mut c_void;
    pub type WNDPROC = Option<
        unsafe extern "system" fn(HWND, u32, usize, isize) -> isize,
    >;

    pub const WS_CHILD: u32 = 0x4000_0000;
    pub const WS_CLIPSIBLINGS: u32 = 0x0400_0000;
    pub const WS_CLIPCHILDREN: u32 = 0x0200_0000;
    pub const WS_DISABLED: u32 = 0x0800_0000;
    pub const GWL_STYLE: i32 = -16;
    pub const SW_HIDE: i32 = 0;
    pub const SW_SHOW: i32 = 5;
    pub const SWP_NOSIZE: u32 = 0x0001;
    pub const SWP_NOMOVE: u32 = 0x0002;
    pub const SWP_NOZORDER: u32 = 0x0004;
    pub const SWP_FRAMECHANGED: u32 = 0x0020;
    pub const BLACK_BRUSH: i32 = 4;

    #[repr(C)]
    pub struct WNDCLASSW {
        pub style: u32,
        pub lpfn_wnd_proc: WNDPROC,
        pub cb_cls_extra: i32,
        pub cb_wnd_extra: i32,
        pub h_instance: HINSTANCE,
        pub h_icon: *mut c_void,
        pub h_cursor: *mut c_void,
        pub hbr_background: HBRUSH,
        pub lpsz_menu_name: *const u16,
        pub lpsz_class_name: *const u16,
    }

    #[link(name = "kernel32")]
    extern "system" {
        pub fn GetModuleHandleW(lpModuleName: *const u16) -> HINSTANCE;
    }

    #[link(name = "gdi32")]
    extern "system" {
        pub fn GetStockObject(i: i32) -> *mut c_void;
    }

    #[link(name = "user32")]
    extern "system" {
        pub fn DefWindowProcW(hWnd: HWND, msg: u32, wParam: usize, lParam: isize) -> isize;
        pub fn RegisterClassW(lpWndClass: *const WNDCLASSW) -> u16;
        pub fn GetWindowLongW(hWnd: HWND, nIndex: i32) -> i32;
        pub fn SetWindowLongW(hWnd: HWND, nIndex: i32, dwNewLong: i32) -> i32;
        pub fn SetWindowPos(
            hWnd: HWND,
            hWndInsertAfter: HWND,
            x: i32,
            y: i32,
            cx: i32,
            cy: i32,
            uFlags: u32,
        ) -> i32;
        pub fn CreateWindowExW(
            dwExStyle: u32,
            lpClassName: *const u16,
            lpWindowName: *const u16,
            dwStyle: u32,
            x: i32,
            y: i32,
            nWidth: i32,
            nHeight: i32,
            hWndParent: HWND,
            hMenu: *mut c_void,
            hInstance: HINSTANCE,
            lpParam: *mut c_void,
        ) -> HWND;
        pub fn MoveWindow(
            hWnd: HWND,
            x: i32,
            y: i32,
            nWidth: i32,
            nHeight: i32,
            bRepaint: i32,
        ) -> i32;
        pub fn ShowWindow(hWnd: HWND, nCmdShow: i32) -> i32;
        pub fn DestroyWindow(hWnd: HWND) -> i32;
    }

    static REGISTER_ONCE: Once = Once::new();

    pub fn ensure_host_class(class_name: &[u16]) -> HINSTANCE {
        let hinst = unsafe { GetModuleHandleW(std::ptr::null()) };
        REGISTER_ONCE.call_once(|| unsafe {
            let wc = WNDCLASSW {
                style: 0,
                lpfn_wnd_proc: Some(DefWindowProcW),
                cb_cls_extra: 0,
                cb_wnd_extra: 0,
                h_instance: hinst,
                h_icon: std::ptr::null_mut(),
                h_cursor: std::ptr::null_mut(),
                hbr_background: GetStockObject(BLACK_BRUSH),
                lpsz_menu_name: std::ptr::null(),
                lpsz_class_name: class_name.as_ptr(),
            };
            let _ = RegisterClassW(&wc);
        });
        hinst
    }
}

/// Manages a native Win32 child HWND parented to the eframe window so mpv can render
/// directly inside the NewPipe Video Detail Page via `--wid=<hwnd>`.
pub struct EmbeddedHost {
    hwnd: isize,
    last_rect: (i32, i32, i32, i32),
    visible: bool,
}

impl EmbeddedHost {
    #[cfg(windows)]
    pub fn new(parent_hwnd: isize) -> Option<Self> {
        if parent_hwnd == 0 {
            return None;
        }
        let class_name: Vec<u16> = "RustPipeVideoHost\0".encode_utf16().collect();
        let title: Vec<u16> = "\0".encode_utf16().collect();
        let hinst = win32::ensure_host_class(&class_name);
        let parent = parent_hwnd as *mut c_void;
        unsafe {
            // Prevent eframe's OpenGL surface from painting over the embedded mpv child HWND
            let pstyle = win32::GetWindowLongW(parent, win32::GWL_STYLE) as u32;
            if (pstyle & win32::WS_CLIPCHILDREN) == 0 {
                win32::SetWindowLongW(
                    parent,
                    win32::GWL_STYLE,
                    (pstyle | win32::WS_CLIPCHILDREN) as i32,
                );
                win32::SetWindowPos(
                    parent,
                    ptr::null_mut(),
                    0,
                    0,
                    0,
                    0,
                    win32::SWP_NOMOVE
                        | win32::SWP_NOSIZE
                        | win32::SWP_NOZORDER
                        | win32::SWP_FRAMECHANGED,
                );
            }
        }
        let hwnd = unsafe {
            win32::CreateWindowExW(
                0,
                class_name.as_ptr(),
                title.as_ptr(),
                win32::WS_CHILD
                    | win32::WS_CLIPSIBLINGS
                    | win32::WS_CLIPCHILDREN
                    | win32::WS_DISABLED,
                0,
                0,
                1,
                1,
                parent,
                ptr::null_mut(),
                hinst,
                ptr::null_mut(),
            )
        };
        if hwnd.is_null() {
            None
        } else {
            Some(Self {
                hwnd: hwnd as isize,
                last_rect: (0, 0, 1, 1),
                visible: false,
            })
        }
    }

    #[cfg(not(windows))]
    pub fn new(_parent_hwnd: isize) -> Option<Self> {
        None
    }

    pub fn wid(&self) -> isize {
        self.hwnd
    }

    #[cfg(windows)]
    pub fn set_bounds(&mut self, x: i32, y: i32, w: i32, h: i32) {
        let rect = (x, y, w.max(1), h.max(1));
        if rect != self.last_rect {
            self.last_rect = rect;
            unsafe {
                win32::MoveWindow(
                    self.hwnd as *mut c_void,
                    rect.0,
                    rect.1,
                    rect.2,
                    rect.3,
                    1,
                );
            }
        }
        self.ensure_visible();
    }

    #[cfg(windows)]
    pub fn ensure_visible(&mut self) {
        if !self.visible {
            self.visible = true;
            unsafe {
                win32::ShowWindow(self.hwnd as *mut c_void, win32::SW_SHOW);
            }
        }
    }

    #[cfg(windows)]
    pub fn hide(&mut self) {
        if self.visible {
            self.visible = false;
            unsafe {
                win32::ShowWindow(self.hwnd as *mut c_void, win32::SW_HIDE);
            }
        }
    }

    #[cfg(not(windows))]
    pub fn set_bounds(&mut self, _x: i32, _y: i32, _w: i32, _h: i32) {}

    #[cfg(not(windows))]
    pub fn ensure_visible(&mut self) {}

    #[cfg(not(windows))]
    pub fn hide(&mut self) {}
}

impl Drop for EmbeddedHost {
    fn drop(&mut self) {
        #[cfg(windows)]
        if self.hwnd != 0 {
            unsafe {
                win32::DestroyWindow(self.hwnd as *mut c_void);
            }
        }
    }
}
