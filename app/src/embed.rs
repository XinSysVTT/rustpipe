use std::ffi::c_void;
use std::ptr;

#[cfg(windows)]
mod win32 {
    use std::ffi::c_void;

    pub type HWND = *mut c_void;
    pub const WS_CHILD: u32 = 0x4000_0000;
    pub const SS_BLACKRECT: u32 = 0x0000_0004;
    pub const WS_CLIPSIBLINGS: u32 = 0x0400_0000;
    pub const WS_CLIPCHILDREN: u32 = 0x0200_0000;
    pub const WS_DISABLED: u32 = 0x0800_0000;
    pub const SW_HIDE: i32 = 0;
    pub const SW_SHOW: i32 = 5;

    #[link(name = "user32")]
    extern "system" {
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
            hInstance: *mut c_void,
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
        let class_name: Vec<u16> = "STATIC\0".encode_utf16().collect();
        let title: Vec<u16> = "\0".encode_utf16().collect();
        let hwnd = unsafe {
            win32::CreateWindowExW(
                0,
                class_name.as_ptr(),
                title.as_ptr(),
                win32::WS_CHILD
                    | win32::WS_CLIPSIBLINGS
                    | win32::WS_CLIPCHILDREN
                    | win32::WS_DISABLED
                    | win32::SS_BLACKRECT,
                0,
                0,
                1,
                1,
                parent_hwnd as *mut c_void,
                ptr::null_mut(),
                ptr::null_mut(),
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
